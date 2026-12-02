-- horsies schema migration 1012: the release line, its write fence, and the release line of each live worker.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1012 is refused by the checksum.
--
-- The release line is the number of the cluster contract (core/contract/release_line). Two builds of one line share
-- the contract; a build of another line does not write into the database of this line. The line that this database
-- admits changes only through an advance: a request, a drain of the workers of the older line, the advance migrations,
-- and a settle.
--
-- Changes:
-- - horsies_release_line: new table, at most one row: the settled line, and the advance in progress (requested or
--   migrating). The table also holds the record of a refused advance migration (migration_failed_at,
--   migration_failed_version, migration_failed_sqlstate, migration_failure; all NULL until a failure is recorded).
--   This migration writes no row: the install writes the first row, SETTLED at the line of its own build, in the
--   transaction of the last migration that it applies (horsies_settle_first_line). Until then the fence admits no
--   line.
-- - horsies_release_line_advance_key, horsies_release_line_fence_answer, horsies_release_line_fence_stage,
--   horsies_release_line_fence, horsies_release_line_fence_admitting, horsies_release_line_fence_migrating,
--   horsies_release_line_admit_write, horsies_release_line_state,
--   horsies_release_line_stage, horsies_settle_first_line, horsies_request_line_advance,
--   horsies_live_workers_below_line, horsies_begin_line_migration, horsies_settle_line_advance,
--   horsies_withdraw_line_advance, horsies_end_worker_liveness: new.
-- - horsies_worker_liveness: four nullable columns (release_line, regain_bound_ms, outage_tolerance_ms,
--   lock_release_bound_ms), written together at each take. A row of a build before this change holds none of them.
-- - horsies_take_worker_liveness: takes the worker's release line and its three bounds, checks the line before it
--   tries the lock, and answers a closed text in place of a boolean. The one-argument form is dropped.
-- - horsies_unheld_worker_owners: also returns each owner's recorded regain bound (NULL when not recorded).
-- - horsies_enqueue_task, horsies_fire_schedule, horsies_workflow_start, horsies_cancel_task, horsies_workflow_pause,
--   horsies_workflow_resume, horsies_workflow_cancel: the writer's release line as the last argument, checked first
--   (horsies_release_line_admit_write). The forms without the line are dropped, so a build of an earlier line that
--   calls them gets 42883.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract.
--
-- Locks: ACCESS EXCLUSIVE on horsies_worker_liveness from the ADD COLUMN until the commit. The constraints are added
-- NOT VALID and then validated in the same transaction, so the validation scans the rows under that ACCESS EXCLUSIVE
-- lock (the new columns hold only NULL, so every row passes); the NOT VALID form does not lower the lock here. The
-- function replacements lock only the function rows of the catalog. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- The release line
------------------------------------------------------------------------------------------------------------------------

-- The release line of the database: at most one row (the horsies_client_family pattern). The table holds no row
-- between this migration and the end of the install that applies it (horsies_settle_first_line); a database whose
-- install stopped in between holds no row until the next install ends.
-- - state SETTLED: settled_line is admitted; target_line, requested_at, requested_by and migrating_at are NULL.
-- - state ADVANCE_REQUESTED: an operator asked to advance to target_line (> settled_line); the workers of
--   settled_line drain; writers of settled_line are still admitted. requested_at and requested_by are set,
--   migrating_at is NULL.
-- - state MIGRATING: the advance migrations started; no line is admitted for writes. requested_at, requested_by and
--   migrating_at are set.
-- requested_by is the run identity of the advance request (host, process id, start time): at most 512 characters
-- (declared: a host name of at most 253 characters, a process id and a timestamp fit with room).
-- migration_failed_*: the last advance migration that the server refused with a permanent error, in MIGRATING: when,
-- its version, its SQLSTATE (five characters) and the error text (1 to 1024 characters). All four or none (the CHECK
-- horsies_release_line_failure_record).
CREATE TABLE horsies_release_line (
    only_row boolean NOT NULL,
    state text NOT NULL,
    settled_line integer NOT NULL,
    settled_at timestamp with time zone NOT NULL,
    target_line integer,
    requested_at timestamp with time zone,
    requested_by text,
    migrating_at timestamp with time zone,
    migration_failed_at timestamp with time zone,
    migration_failed_version bigint,
    migration_failed_sqlstate text,
    migration_failure text,
    CONSTRAINT horsies_release_line_pkey PRIMARY KEY (only_row),
    CONSTRAINT horsies_release_line_only_row CHECK (only_row),
    CONSTRAINT horsies_release_line_state_known CHECK (state IN ('SETTLED', 'ADVANCE_REQUESTED', 'MIGRATING')),
    CONSTRAINT horsies_release_line_settled_line_range CHECK (settled_line BETWEEN 1 AND 65535),
    CONSTRAINT horsies_release_line_target_line_range CHECK (
        target_line IS NULL OR (target_line BETWEEN 1 AND 65535 AND target_line > settled_line)
    ),
    CONSTRAINT horsies_release_line_requested_by_length CHECK (
        requested_by IS NULL OR char_length(requested_by) BETWEEN 1 AND 512
    ),
    CONSTRAINT horsies_release_line_failure_record CHECK (
        num_nulls(migration_failed_at, migration_failed_version, migration_failed_sqlstate, migration_failure) IN (0, 4)
        AND (migration_failed_at IS NULL OR state = 'MIGRATING')
        AND (migration_failed_version IS NULL OR migration_failed_version >= 1000)
        AND (migration_failed_sqlstate IS NULL OR migration_failed_sqlstate ~ '^[0-9A-Z]{5}$')
        AND (migration_failure IS NULL OR char_length(migration_failure) BETWEEN 1 AND 1024)
    ),
    CONSTRAINT horsies_release_line_shape CHECK (
        CASE state
            WHEN 'SETTLED' THEN num_nulls(target_line, requested_at, requested_by, migrating_at) = 4
            WHEN 'ADVANCE_REQUESTED' THEN
                num_nonnulls(target_line, requested_at, requested_by) = 3 AND migrating_at IS NULL
            WHEN 'MIGRATING' THEN num_nonnulls(target_line, requested_at, requested_by, migrating_at) = 4
        END
    )
);

-- horsies_release_line_advance_key: the key of the session advisory lock that a running advance (the operator
-- command) holds for its whole run.
--
-- Guarantee: hashtextextended('horsies-release-line-advance', 0); one key per database. A request whose holder lock
-- no session holds is abandoned.
-- Locks: none. Reads nothing.
CREATE FUNCTION horsies_release_line_advance_key() RETURNS bigint
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT hashtextextended('horsies-release-line-advance', 0) $$;

-- horsies_release_line_fence_answer: internal. The answer of the write fence for p_line; only
-- horsies_release_line_fence calls it.
--
-- Guarantee: the body holds the admitted line as a constant. Only two functions replace the body, together with the
-- body of horsies_release_line_fence_stage, each in the transaction of a transition that writes its state and under
-- ACCESS EXCLUSIVE on horsies_release_line: horsies_release_line_fence_admitting (one line admitted;
-- horsies_settle_first_line and horsies_settle_line_advance call it) and horsies_release_line_fence_migrating (no line
-- admitted; horsies_begin_line_migration calls it). This text is the body before the first settle, when the table
-- holds no row: no line is admitted, and every line answers LINE_NOT_YET_ADVANCED (no line has settled, so every
-- writer's line is newer than the database).
-- Arguments: p_line, checked by horsies_release_line_fence.
-- Locks: none.
CREATE FUNCTION horsies_release_line_fence_answer(p_line integer) RETURNS text
    LANGUAGE plpgsql VOLATILE
    AS $$
BEGIN
    RETURN 'LINE_NOT_YET_ADVANCED';
END
$$;

-- horsies_release_line_fence_stage: the stage of the release line that the current body of
-- horsies_release_line_fence_answer was built from: state, settled_line, target_line.
--
-- Guarantee:
-- - The body holds the stage as constants. horsies_release_line_fence_admitting and
--   horsies_release_line_fence_migrating replace it together with the body of horsies_release_line_fence_answer, in
--   one transaction under ACCESS EXCLUSIVE on horsies_release_line. A transaction that called horsies_release_line_fence
--   holds ACCESS SHARE on horsies_release_line, so neither body changes until it ends, and this function answers the
--   stage of the answer that the fence gave it. It reads no row: the answer holds also in a REPEATABLE READ or
--   SERIALIZABLE transaction whose snapshot is older than the last transition, where the row of the table is the row
--   of that older snapshot.
-- - SETTLED at the admitted line (target_line NULL), or MIGRATING from the settled line to the target line. The
--   stage ADVANCE_REQUESTED does not change the fence, so it is never answered: a request answers SETTLED at the line
--   that its writers keep.
-- - This text is the body before the first settle: no row (no line has settled).
-- Arguments: none. Call it after horsies_release_line_fence in the same transaction.
-- Locks: none.
CREATE FUNCTION horsies_release_line_fence_stage()
RETURNS TABLE(state text, settled_line integer, target_line integer)
    LANGUAGE plpgsql VOLATILE
    AS $$
BEGIN
    RETURN;
END
$$;

-- horsies_release_line_fence_admitting: internal. Replaces the body of horsies_release_line_fence_answer so that it
-- admits p_line: p_line answers ADMITTED, a lower line LINE_ADVANCED, a higher line LINE_NOT_YET_ADVANCED; and the body
-- of horsies_release_line_fence_stage so that it answers SETTLED at p_line. Only horsies_settle_first_line and
-- horsies_settle_line_advance call it, in the transaction that writes the settled line. It takes ACCESS EXCLUSIVE on
-- horsies_release_line itself (a no-op for those callers, which hold it), so no fence caller reads the two bodies
-- of two different moments.
-- Arguments: p_line 1..65535 (else 22023).
-- Locks: ACCESS EXCLUSIVE on horsies_release_line until the transaction ends (it waits behind every open fence
--   caller; the caller's lock_timeout applies), and the function rows of horsies_release_line_fence_answer and
--   horsies_release_line_fence_stage in the catalog. It does not commit.
CREATE FUNCTION horsies_release_line_fence_admitting(p_line integer) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_line IS NULL OR p_line < 1 OR p_line > 65535 THEN
        RAISE EXCEPTION 'horsies_release_line_fence_admitting: the release line must be 1 to 65535, got %', p_line
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;
    EXECUTE format(
        $body$CREATE OR REPLACE FUNCTION horsies_release_line_fence_answer(p_line integer) RETURNS text
    LANGUAGE plpgsql VOLATILE
    AS $answer$
BEGIN
    IF p_line = %1$s THEN
        RETURN 'ADMITTED';
    ELSIF p_line < %1$s THEN
        RETURN 'LINE_ADVANCED';
    ELSE
        RETURN 'LINE_NOT_YET_ADVANCED';
    END IF;
END
$answer$
$body$,
        p_line
    );
    EXECUTE format(
        $body$CREATE OR REPLACE FUNCTION horsies_release_line_fence_stage()
RETURNS TABLE(state text, settled_line integer, target_line integer)
    LANGUAGE plpgsql VOLATILE
    AS $stage$
BEGIN
    RETURN QUERY SELECT 'SETTLED'::text, %1$s::integer, NULL::integer;
END
$stage$
$body$,
        p_line
    );
END
$$;

-- horsies_release_line_fence_migrating: internal. Replaces the body of horsies_release_line_fence_answer so that it
-- admits no line: a line up to p_from_line answers LINE_ADVANCED, a higher line LINE_NOT_YET_ADVANCED; and the body of
-- horsies_release_line_fence_stage so that it answers MIGRATING from p_from_line to p_to_line. Only
-- horsies_begin_line_migration calls it, in the transaction that writes MIGRATING. It takes ACCESS EXCLUSIVE on
-- horsies_release_line itself (a no-op for that caller, which holds it), so no fence caller reads the two bodies of
-- two different moments.
-- Arguments: p_from_line and p_to_line 1..65535 with p_to_line above p_from_line (else 22023).
-- Locks: ACCESS EXCLUSIVE on horsies_release_line until the transaction ends (it waits behind every open fence
--   caller; the caller's lock_timeout applies), and the function rows of horsies_release_line_fence_answer and
--   horsies_release_line_fence_stage in the catalog. It does not commit.
CREATE FUNCTION horsies_release_line_fence_migrating(p_from_line integer, p_to_line integer) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_from_line IS NULL OR p_to_line IS NULL OR p_from_line < 1 OR p_to_line > 65535
        OR p_to_line <= p_from_line THEN
        RAISE EXCEPTION 'horsies_release_line_fence_migrating: the lines must be 1 to 65535 with the target above the source, got % and %',
            p_from_line, p_to_line
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;
    EXECUTE format(
        $body$CREATE OR REPLACE FUNCTION horsies_release_line_fence_answer(p_line integer) RETURNS text
    LANGUAGE plpgsql VOLATILE
    AS $answer$
BEGIN
    IF p_line <= %1$s THEN
        RETURN 'LINE_ADVANCED';
    ELSE
        RETURN 'LINE_NOT_YET_ADVANCED';
    END IF;
END
$answer$
$body$,
        p_from_line
    );
    EXECUTE format(
        $body$CREATE OR REPLACE FUNCTION horsies_release_line_fence_stage()
RETURNS TABLE(state text, settled_line integer, target_line integer)
    LANGUAGE plpgsql VOLATILE
    AS $stage$
BEGIN
    RETURN QUERY SELECT 'MIGRATING'::text, %1$s::integer, %2$s::integer;
END
$stage$
$body$,
        p_from_line,
        p_to_line
    );
END
$$;

-- horsies_release_line_fence: whether a writer of release line p_line may write.
--
-- Guarantee:
-- - Answers ADMITTED, LINE_ADVANCED (the writer's line is older than the line it would need) or LINE_NOT_YET_ADVANCED
--   (the writer's line is newer, or the advance migrations run), from the body of
--   horsies_release_line_fence_answer as the current catalog holds it.
-- - It takes ACCESS SHARE on horsies_release_line before it calls the answer function. A transaction that takes a
--   relation lock for the first time reads the catalog changes that committed before (the invalidation messages),
--   so the call reads the body that the last transition committed, also in a REPEATABLE READ or SERIALIZABLE
--   transaction whose snapshot is older and with a prepared statement. A transaction that already holds the lock
--   keeps it until it ends, and every function that replaces the answer (horsies_settle_first_line,
--   horsies_begin_line_migration, horsies_settle_line_advance) takes ACCESS EXCLUSIVE on horsies_release_line first,
--   so no replacement commits while a transaction that called the fence is open: no transaction reads two answers.
-- - It reads no row: the line row is read from the snapshot of the caller, which can be older than a transition. A
--   caller that needs the stage of the answer reads horsies_release_line_fence_stage after this call.
-- Arguments: p_line 1..65535 (else 22023).
-- Locks: ACCESS SHARE on horsies_release_line until the caller's transaction ends. It waits behind a replacement of
--   the answer that holds or waits for ACCESS EXCLUSIVE, at most the lock_timeout of that replacement.
CREATE FUNCTION horsies_release_line_fence(p_line integer) RETURNS text
    LANGUAGE plpgsql VOLATILE
    AS $$
BEGIN
    IF p_line IS NULL OR p_line < 1 OR p_line > 65535 THEN
        RAISE EXCEPTION 'horsies_release_line_fence: the release line must be 1 to 65535, got %', p_line
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS SHARE MODE;
    RETURN horsies_release_line_fence_answer(p_line);
END
$$;

-- horsies_release_line_admit_write: the fence of a plain write of a producer: returns when the fence admits p_line,
-- else raises.
--
-- Guarantee:
-- - ADMITTED: returns.
-- - LINE_ADVANCED: raises SQLSTATE HR001 ("release line advanced"): the writer's build is older than the line this
--   database admits, and the same write is refused again. Class HR is not a transient class of the core.
-- - LINE_NOT_YET_ADVANCED: raises SQLSTATE 55H02 ("release line not yet advanced"): the writer's build is newer, or
--   the advance migrations run; the write can succeed after the settle. Class 55 is a transient class of the core.
-- - The message names the writer function and the writer's line. A raise rolls back the caller's statement, so
--   nothing of the write commits.
-- Arguments: p_line 1..65535 (else 22023, by the fence); p_writer the name of the calling function (not NULL, else
--   22023).
-- Locks: those of horsies_release_line_fence.
CREATE FUNCTION horsies_release_line_admit_write(p_line integer, p_writer text) RETURNS void
    LANGUAGE plpgsql VOLATILE
    AS $$
DECLARE
    v_answer text;
BEGIN
    IF p_writer IS NULL THEN
        RAISE EXCEPTION 'horsies_release_line_admit_write: the writer must not be NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_answer := horsies_release_line_fence(p_line);
    CASE v_answer
        WHEN 'ADMITTED' THEN
            RETURN;
        WHEN 'LINE_ADVANCED' THEN
            RAISE EXCEPTION '%: release line % is older than the admitted line; this build cannot write here',
                p_writer, p_line
                USING ERRCODE = 'HR001';
        WHEN 'LINE_NOT_YET_ADVANCED' THEN
            RAISE EXCEPTION '%: release line % is not admitted yet: an older line, or an advance is migrating',
                p_writer, p_line
                USING ERRCODE = '55H02';
    END CASE;
END
$$;

-- horsies_release_line_state: the stored release line, and whether a running advance holds its holder lock.
--
-- Guarantee: one row: the columns of horsies_release_line in the snapshot of this statement, and advance_holder
-- LIVE when a session of this database holds the advisory lock of horsies_release_line_advance_key() (one read of
-- pg_locks), else ABANDONED. A function of every line from this one on: a build reads it after a write that met a
-- missing function (42883 or 42P01).
-- Locks: ACCESS SHARE on horsies_release_line (its SELECT) until the caller's transaction ends. It waits behind a
--   transition (horsies_begin_line_migration, horsies_settle_line_advance, horsies_settle_first_line) that holds or
--   waits for ACCESS EXCLUSIVE, at most the lock_timeout of that transition. A reader whose statement bound is
--   shorter than that lock_timeout (a periodic probe of the line) can meet its own bound while a transition waits.
-- Returns no row when the table holds no row: no line has settled (an install stopped after this migration and before
-- the last migration of its chain; the next install settles it).
CREATE FUNCTION horsies_release_line_state()
RETURNS TABLE(
    state text,
    settled_line integer,
    settled_at timestamp with time zone,
    target_line integer,
    requested_at timestamp with time zone,
    requested_by text,
    migrating_at timestamp with time zone,
    advance_holder text
)
    LANGUAGE plpgsql STABLE
    AS $$
#variable_conflict use_column
DECLARE
    v_line horsies_release_line;
BEGIN
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    RETURN QUERY
    SELECT
        v_line.state,
        v_line.settled_line,
        v_line.settled_at,
        v_line.target_line,
        v_line.requested_at,
        v_line.requested_by,
        v_line.migrating_at,
        CASE
            WHEN EXISTS (
                -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
                SELECT 1
                FROM pg_locks l
                WHERE l.locktype = 'advisory'
                  AND l.objsubid = 1
                  AND l.granted
                  AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
                  AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_release_line_advance_key()
            ) THEN 'LIVE'
            ELSE 'ABANDONED'
        END;
END
$$;

-- horsies_release_line_stage: the stored release line, with no read of the advance holder lock: the read of the
-- periodic liveness probe of every worker, which needs no holder.
--
-- Guarantee: one row: state, settled_line and target_line of horsies_release_line in the snapshot of this statement.
-- It reads no pg_locks.
-- Locks: ACCESS SHARE on horsies_release_line (its SELECT) until the caller's transaction ends. It waits behind a
--   transition (horsies_begin_line_migration, horsies_settle_line_advance, horsies_settle_first_line) that holds or
--   waits for ACCESS EXCLUSIVE, at most the lock_timeout of that transition. A reader whose statement bound is
--   shorter than that lock_timeout (a periodic probe of the line) can meet its own bound while a transition waits.
-- Returns no row when the table holds no row: no line has settled.
CREATE FUNCTION horsies_release_line_stage()
RETURNS TABLE(state text, settled_line integer, target_line integer)
    LANGUAGE sql STABLE
    AS $$
SELECT r.state, r.settled_line, r.target_line
FROM horsies_release_line r
WHERE r.only_row
$$;

-- horsies_settle_first_line: the first row of the table: SETTLED at p_line, the line of the installing build.
--
-- Guarantee:
-- - The table holds no row: writes SETTLED at p_line (settled_at = statement_timestamp()) and replaces the body of
--   horsies_release_line_fence_answer so that it admits p_line (horsies_release_line_fence_admitting). Answers
--   SETTLED. The install calls it in the transaction of the last migration that it applies, so the first line, the
--   fence and the schema commit together.
-- - The table holds a row (any state): writes nothing; answers LINE_RECORDED. A later install of the same database
--   meets this answer; a line already recorded changes only through an advance.
-- Arguments: p_line 1..65535 (else 22023).
-- Locks: none when the table holds a row. Else ACCESS EXCLUSIVE on horsies_release_line until the transaction ends
--   (it waits until every transaction that called the fence ended). Only the install calls it, under the install
--   lock, so no second session inserts the row meanwhile. It does not commit.
CREATE FUNCTION horsies_settle_first_line(p_line integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_line IS NULL OR p_line < 1 OR p_line > 65535 THEN
        RAISE EXCEPTION 'horsies_settle_first_line: the release line must be 1 to 65535, got %', p_line
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_release_line r WHERE r.only_row) THEN
        RETURN 'LINE_RECORDED';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT 1 FROM horsies_release_line r WHERE r.only_row) THEN
        RETURN 'LINE_RECORDED';
    END IF;
    INSERT INTO horsies_release_line (only_row, state, settled_line, settled_at)
    VALUES (true, 'SETTLED', p_line, statement_timestamp());
    PERFORM horsies_release_line_fence_admitting(p_line);
    RETURN 'SETTLED';
END
$$;

-- horsies_request_line_advance: request the advance from p_from_line to p_to_line.
--
-- Guarantee:
-- - SETTLED at p_from_line: writes ADVANCE_REQUESTED with target p_to_line, requested_at = statement_timestamp() and
--   requested_by; answers REQUESTED. The fence does not change: writers of p_from_line stay admitted.
-- - ADVANCE_REQUESTED from p_from_line to p_to_line: writes nothing; answers ALREADY_REQUESTED.
-- - Any other state (another settled line, another target, MIGRATING), or no row (no line has settled): writes
--   nothing; answers NOT_SETTLED_AT_FROM.
-- - Every answer returns the stored state after the call: state, settled_line, target_line (all NULL when the table
--   holds no row).
-- Arguments: p_from_line and p_to_line 1..65535 with p_to_line > p_from_line; p_requested_by 1..512 characters (else
--   22023).
-- Locks: the line row (FOR UPDATE), until the transaction ends. It does not commit.
CREATE FUNCTION horsies_request_line_advance(p_from_line integer, p_to_line integer, p_requested_by text)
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
--   recorded line is below p_to_line or not recorded: writes MIGRATING (migrating_at = statement_timestamp()) and
--   replaces the body of horsies_release_line_fence_answer so that it admits no line: a line up to the settled line
--   answers LINE_ADVANCED, a higher line LINE_NOT_YET_ADVANCED (horsies_release_line_fence_migrating, which also makes
--   horsies_release_line_fence_stage answer MIGRATING from the settled line to p_to_line). Answers MIGRATING. State and
--   bodies commit together.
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
CREATE FUNCTION horsies_begin_line_migration(p_to_line integer) RETURNS text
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
    UPDATE horsies_release_line r SET state = 'MIGRATING', migrating_at = statement_timestamp() WHERE r.only_row;
    PERFORM horsies_release_line_fence_migrating(v_line.settled_line, p_to_line);
    RETURN 'MIGRATING';
END
$$;

-- horsies_settle_line_advance: settle the advance to p_to_line.
--
-- Guarantee:
-- - MIGRATING to p_to_line: writes SETTLED at p_to_line (settled_at = statement_timestamp(); target_line,
--   requested_at, requested_by and migrating_at NULL) and replaces the body of horsies_release_line_fence_answer so
--   that it admits p_to_line, and the body of horsies_release_line_fence_stage so that it answers SETTLED at p_to_line
--   (horsies_release_line_fence_admitting). Answers SETTLED. The caller runs it in the
--   transaction of the last advance migration, so the settled line, the fence and the schema of the line commit
--   together.
-- - MIGRATING to another line: answers OTHER_TARGET; changes nothing.
-- - SETTLED, ADVANCE_REQUESTED, or no row (no line has settled): answers NOT_MIGRATING; changes nothing.
-- Precondition (else 25000, invalid_transaction_state; nothing changes): lock_timeout is not 0, as
--   horsies_begin_line_migration.
-- Arguments: p_to_line 1..65535 (else 22023).
-- Locks: ACCESS EXCLUSIVE on horsies_release_line first, until the transaction ends (as horsies_begin_line_migration).
--   It does not commit.
CREATE FUNCTION horsies_settle_line_advance(p_to_line integer) RETURNS text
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
        migrating_at = NULL
    WHERE r.only_row;
    PERFORM horsies_release_line_fence_admitting(p_to_line);
    RETURN 'SETTLED';
END
$$;

-- horsies_withdraw_line_advance: withdraw an abandoned advance request to p_expected_to_line.
--
-- Guarantee:
-- - ADVANCE_REQUESTED to p_expected_to_line, and no session of this database holds the advance holder lock: writes
--   SETTLED at the settled line (settled_at unchanged; target_line, requested_at and requested_by NULL); answers
--   WITHDRAWN. The fence does not change: the settled line stayed admitted.
-- - ADVANCE_REQUESTED to p_expected_to_line with a live holder: answers HOLDER_LIVE; changes nothing.
-- - MIGRATING: answers MIGRATION_STARTED; changes nothing (a migrating advance is never withdrawn).
-- - SETTLED, ADVANCE_REQUESTED to another line, or no row (no line has settled): answers NOT_REQUESTED; changes
--   nothing.
-- Arguments: p_expected_to_line 1..65535 (else 22023).
-- Locks: the line row (FOR UPDATE), until the transaction ends. It does not commit.
CREATE FUNCTION horsies_withdraw_line_advance(p_expected_to_line integer) RETURNS text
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
        requested_by = NULL
    WHERE r.only_row;
    RETURN 'WITHDRAWN';
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The release line and the bounds of each live worker
------------------------------------------------------------------------------------------------------------------------

-- release_line: the worker's release line. regain_bound_ms: the longest the worker runs a task without a confirmed
-- hold of its liveness lock. outage_tolerance_ms: the declared outage tolerance of its app (0 for none; at most
-- 3600000, the largest declared duration). lock_release_bound_ms: the longest time from the worker's stop until its
-- liveness lock is free. All four are written by each take, or none (a row of a build before this change).
ALTER TABLE horsies_worker_liveness
    ADD COLUMN release_line integer,
    ADD COLUMN regain_bound_ms bigint,
    ADD COLUMN outage_tolerance_ms bigint,
    ADD COLUMN lock_release_bound_ms bigint;

ALTER TABLE horsies_worker_liveness
    ADD CONSTRAINT horsies_worker_liveness_release_line_range CHECK (
        release_line IS NULL OR release_line BETWEEN 1 AND 65535
    ) NOT VALID,
    ADD CONSTRAINT horsies_worker_liveness_bounds_positive CHECK (
        (regain_bound_ms IS NULL OR regain_bound_ms > 0)
        AND (outage_tolerance_ms IS NULL OR outage_tolerance_ms BETWEEN 0 AND 3600000)
        AND (lock_release_bound_ms IS NULL OR lock_release_bound_ms > 0)
    ) NOT VALID,
    ADD CONSTRAINT horsies_worker_liveness_record_together CHECK (
        num_nulls(release_line, regain_bound_ms, outage_tolerance_ms, lock_release_bound_ms) IN (0, 4)
    ) NOT VALID;

ALTER TABLE horsies_worker_liveness VALIDATE CONSTRAINT horsies_worker_liveness_release_line_range;
ALTER TABLE horsies_worker_liveness VALIDATE CONSTRAINT horsies_worker_liveness_bounds_positive;
ALTER TABLE horsies_worker_liveness VALIDATE CONSTRAINT horsies_worker_liveness_record_together;

DROP FUNCTION horsies_take_worker_liveness(text);

-- horsies_take_worker_liveness: one acquisition of the liveness lock of p_worker_id by this session, with its
-- generation, its release line and its bounds.
--
-- Guarantee:
-- - It reads the line first, before it tries the lock: the fence answer for p_release_line
--   (horsies_release_line_fence, from the current catalog, which takes ACCESS SHARE on horsies_release_line until the
--   transaction ends), then the line row. The take is admitted only when the fence answers ADMITTED and the row is
--   SETTLED at p_release_line. Otherwise it writes nothing, tries no lock and answers:
--   - LINE_SUPERSEDED: the fence answers LINE_ADVANCED, or p_release_line is below the settled line, or an advance
--     from p_release_line (or from a line above it) is requested or migrating;
--   - LINE_NOT_YET_ADVANCED: the fence answers LINE_NOT_YET_ADVANCED, or p_release_line is above the settled line
--     (an advance to it, if any, has not settled).
--   The fence reads a transition that committed after the snapshot of a REPEATABLE READ caller; the ACCESS SHARE
--   lock makes horsies_begin_line_migration wait until this transaction ended, so it sees the row of a take that
--   read SETTLED before a request committed (horsies_begin_line_migration answers WORKERS_LIVE then).
-- - Admitted: it tries the session advisory lock on horsies_worker_liveness_key(p_worker_id), with no wait. Taken: it
--   writes a new generation for p_worker_id (the next value of horsies_worker_liveness_generation) with p_release_line,
--   p_regain_bound_ms, p_outage_tolerance_ms and p_lock_release_bound_ms into horsies_worker_liveness and answers
--   TAKEN, so the row commits with the caller's transaction. Held by another session: it writes nothing and answers
--   HELD_ELSEWHERE.
-- - The lock is a session lock, and a rollback keeps it: a session whose call failed, or whose transaction did not
--   commit, can hold the lock with no new generation. The caller ends that session.
-- - A worker counts an acquisition only after this call committed. Each hold that a live worker counts then has a
--   generation that commits while the hold lasts, so a regain between two reaper reads changes the generation that
--   the later reads see.
-- Arguments: p_worker_id not NULL; p_release_line 1..65535; p_regain_bound_ms above 0; p_outage_tolerance_ms 0 to
--   3600000; p_lock_release_bound_ms above 0 (else 22023).
-- Locks: the session advisory lock of the key, until the session ends; the row of p_worker_id in
--   horsies_worker_liveness, until the transaction ends; ACCESS SHARE on horsies_release_line until the transaction
--   ends. It waits for a concurrent write of that row, and behind a line transition that holds or waits for ACCESS
--   EXCLUSIVE on horsies_release_line.
-- It does not commit.
-- Returns one row: outcome (TAKEN, HELD_ELSEWHERE, LINE_SUPERSEDED, LINE_NOT_YET_ADVANCED), and the stored line
--   state that the take read: state, settled_line, target_line (target_line NULL in state SETTLED; all three NULL
--   when the table holds no row: no line has settled, the outcome is LINE_NOT_YET_ADVANCED).
-- Python: none (a core addition).
CREATE FUNCTION horsies_take_worker_liveness(
    p_worker_id text,
    p_release_line integer,
    p_regain_bound_ms bigint,
    p_outage_tolerance_ms bigint,
    p_lock_release_bound_ms bigint
)
RETURNS TABLE(outcome text, state text, settled_line integer, target_line integer)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_line horsies_release_line;
    v_admission text;
BEGIN
    IF p_worker_id IS NULL THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: the worker id must not be NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_release_line IS NULL OR p_release_line < 1 OR p_release_line > 65535 THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: the release line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_regain_bound_ms IS NULL OR p_regain_bound_ms <= 0
        OR p_outage_tolerance_ms IS NULL OR p_outage_tolerance_ms < 0 OR p_outage_tolerance_ms > 3600000
        OR p_lock_release_bound_ms IS NULL OR p_lock_release_bound_ms <= 0 THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: the bounds must be above 0, the outage tolerance 0 to 3600000 ms'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_admission := horsies_release_line_fence(p_release_line);
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'LINE_NOT_YET_ADVANCED'::text, NULL::text, NULL::integer, NULL::integer;
        RETURN;
    END IF;
    IF v_admission <> 'ADMITTED' OR v_line.state <> 'SETTLED' OR p_release_line <> v_line.settled_line THEN
        RETURN QUERY SELECT
            CASE
                WHEN v_admission = 'LINE_ADVANCED' THEN 'LINE_SUPERSEDED'
                WHEN v_admission = 'LINE_NOT_YET_ADVANCED' THEN 'LINE_NOT_YET_ADVANCED'
                WHEN p_release_line <= v_line.settled_line THEN 'LINE_SUPERSEDED'
                ELSE 'LINE_NOT_YET_ADVANCED'
            END,
            v_line.state,
            v_line.settled_line,
            v_line.target_line;
        RETURN;
    END IF;
    IF NOT pg_try_advisory_lock(horsies_worker_liveness_key(p_worker_id)) THEN
        RETURN QUERY SELECT 'HELD_ELSEWHERE'::text, v_line.state, v_line.settled_line, v_line.target_line;
        RETURN;
    END IF;
    INSERT INTO horsies_worker_liveness (
        worker_id, generation, release_line, regain_bound_ms, outage_tolerance_ms, lock_release_bound_ms
    )
    VALUES (
        p_worker_id,
        nextval('horsies_worker_liveness_generation'),
        p_release_line,
        p_regain_bound_ms,
        p_outage_tolerance_ms,
        p_lock_release_bound_ms
    )
    ON CONFLICT (worker_id) DO UPDATE SET
        generation = EXCLUDED.generation,
        release_line = EXCLUDED.release_line,
        regain_bound_ms = EXCLUDED.regain_bound_ms,
        outage_tolerance_ms = EXCLUDED.outage_tolerance_ms,
        lock_release_bound_ms = EXCLUDED.lock_release_bound_ms;
    RETURN QUERY SELECT 'TAKEN'::text, v_line.state, v_line.settled_line, v_line.target_line;
END
$$;

-- horsies_end_worker_liveness: delete the liveness row of a worker that ends cleanly, while its session still holds
-- the liveness lock.
--
-- Guarantee:
-- - This session holds the advisory lock of horsies_worker_liveness_key(p_worker_id) (pg_locks of this backend), the
--   worker owns no CLAIMED or RUNNING row of horsies_tasks, and the row of p_worker_id holds p_generation: deletes the
--   row; answers ENDED. A peer then never waits an owner-gone span for this worker.
-- - This session holds the lock and the worker owns a CLAIMED or RUNNING row (its stop left work: an end that was not
--   written, a claim that was not released): deletes nothing; answers OWNS_ROWS. The row stays, so the owner-gone rule
--   recovers those rows after the lock is released.
-- - Otherwise (another session holds the lock, no session holds it, or the row holds another generation or is gone):
--   deletes nothing; answers NOT_HELD.
-- - It does not release the lock: the session end does.
-- Arguments: p_worker_id and p_generation not NULL (else 22023).
-- Locks: the row it deletes, until the transaction ends. It does not commit.
CREATE FUNCTION horsies_end_worker_liveness(p_worker_id text, p_generation bigint) RETURNS text
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_worker_id IS NULL OR p_generation IS NULL THEN
        RAISE EXCEPTION 'horsies_end_worker_liveness: the worker id and the generation are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF NOT EXISTS (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT 1
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.pid = pg_backend_pid()
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
          AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_worker_liveness_key(p_worker_id)
    ) THEN
        RETURN 'NOT_HELD';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM horsies_tasks t
        WHERE t.claimed_by_worker_id = p_worker_id
          AND t.status IN ('CLAIMED', 'RUNNING')
    ) THEN
        RETURN 'OWNS_ROWS';
    END IF;
    DELETE FROM horsies_worker_liveness r
    WHERE r.worker_id = p_worker_id
      AND r.generation = p_generation;
    IF NOT FOUND THEN
        RETURN 'NOT_HELD';
    END IF;
    RETURN 'ENDED';
END
$$;

-- horsies_live_workers_below_line: the liveness rows of workers whose recorded release line is below p_line, or not
-- recorded (a build before this change), for the drain wait of an advance.
--
-- Guarantee:
-- - One row per such row of horsies_worker_liveness, in worker id order (C collation), at most p_batch_size rows, so
--   a cut list is cut at the same place by the next read.
-- - liveness_lock is HELD when a session of this database holds the worker's advisory lock
--   (horsies_worker_liveness_key; one read of pg_locks for the whole statement), else FREE: a FREE row belongs to a
--   worker that ended without a clean end, and waits for the sweep.
-- - release_line, lock_release_bound_ms and regain_bound_ms are the recorded values; all three are NULL for a row of
--   a build before this change.
-- Arguments: p_line 1..65535; p_batch_size 1..10000 (else 22023).
-- Locks: none. It takes no lock and waits for none.
-- Returns: worker_id, release_line, liveness_lock, lock_release_bound_ms, regain_bound_ms.
CREATE FUNCTION horsies_live_workers_below_line(p_line integer, p_batch_size integer)
RETURNS TABLE(
    worker_id text,
    release_line integer,
    liveness_lock text,
    lock_release_bound_ms bigint,
    regain_bound_ms bigint
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
BEGIN
    IF p_line IS NULL OR p_line < 1 OR p_line > 65535 THEN
        RAISE EXCEPTION 'horsies_live_workers_below_line: the line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_batch_size IS NULL OR p_batch_size < 1 OR p_batch_size > 10000 THEN
        RAISE EXCEPTION 'horsies_live_workers_below_line: the batch size must be 1 to 10000'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    RETURN QUERY
    WITH held AS MATERIALIZED (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
    )
    SELECT
        r.worker_id,
        r.release_line,
        CASE
            WHEN EXISTS (SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(r.worker_id))
                THEN 'HELD'
            ELSE 'FREE'
        END,
        r.lock_release_bound_ms,
        r.regain_bound_ms
    FROM horsies_worker_liveness r
    WHERE r.release_line IS NULL OR r.release_line < p_line
    ORDER BY r.worker_id COLLATE "C"
    LIMIT p_batch_size;
END
$$;

DROP FUNCTION horsies_unheld_worker_owners(integer);

-- horsies_unheld_worker_owners: the liveness read of one reaper pass. The owners of CLAIMED and RUNNING rows whose
-- liveness lock no session of this database holds, with the generation of their latest acquisition and their
-- recorded regain bound.
--
-- Guarantee:
-- - Each returned owner owns at least one CLAIMED or RUNNING row, and the lock table (one read of pg_locks for the
--   whole statement) shows no granted advisory lock on its key (horsies_worker_liveness_key) in this database.
-- - generation and regain_bound_ms are the owner's row of horsies_worker_liveness in the snapshot of this statement,
--   which is taken before the lock table read. generation is NULL when the owner has no row: no acquisition is
--   recorded, or the row was deleted (horsies_forget_ended_worker_liveness, horsies_end_worker_liveness).
--   regain_bound_ms is NULL when the owner has no row, or its row was written by a build before migration 1012.
-- - A worker takes its lock with a generation (horsies_take_worker_liveness) before its first claim, and holds it on
--   its own session until it ends; after a lost session it takes the lock again, with a new generation, within its
--   regain bound, or it fails closed. So a returned owner has ended, or is inside that bound, or took the lock again
--   since a read that saw an earlier generation.
-- - The caller judges an owner gone when two reads at least the owner's regain bound plus a margin apart return it at
--   one generation, no read between them left it out or returned another generation, and a read of the generations
--   after the later one (horsies_worker_liveness_generations) still shows that generation. It then recovers the
--   owner's RUNNING and CLAIMED rows with the evidence OWNER_GONE (horsies_stale_running_scan,
--   horsies_finish_stale_attempt, horsies_requeue_stale_claims). An owner with a NULL generation is never judged.
-- - At most p_batch_size owners, in worker id order (C collation), so a cut list is cut at the same place by the
--   next read.
-- Arguments: p_batch_size 1..10000 (else 22023).
-- Locks: none. It takes no lock and waits for none.
-- Returns one row per owner: worker_id, generation, db_now (clock_timestamp() after the lock table read), and
-- regain_bound_ms.
-- Python: none (a core addition; Python recovers the rows of an ended worker by the beat age only).
CREATE FUNCTION horsies_unheld_worker_owners(p_batch_size integer)
RETURNS TABLE(worker_id text, generation bigint, db_now timestamp with time zone, regain_bound_ms bigint)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
BEGIN
    IF p_batch_size IS NULL OR p_batch_size < 1 OR p_batch_size > 10000 THEN
        RAISE EXCEPTION 'horsies_unheld_worker_owners: the batch size must be 1 to 10000'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    RETURN QUERY
    WITH held AS MATERIALIZED (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
    ),
    owners AS (
        SELECT DISTINCT t.claimed_by_worker_id::text AS owner_id
        FROM horsies_tasks t
        WHERE t.status IN ('CLAIMED', 'RUNNING')
          AND t.claimed_by_worker_id IS NOT NULL
    )
    SELECT o.owner_id, r.generation, clock_timestamp(), r.regain_bound_ms
    FROM owners o
    LEFT JOIN horsies_worker_liveness r ON r.worker_id = o.owner_id
    WHERE NOT EXISTS (
        SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(o.owner_id)
    )
    ORDER BY o.owner_id COLLATE "C"
    LIMIT p_batch_size;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Send of one task
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_enqueue_task(
    uuid, text, text, integer, text, text, text, text, boolean, integer, timestamp with time zone,
    timestamp with time zone, text, timestamp with time zone, integer, smallint, bytea, text, uuid, uuid, text, bytea,
    smallint, interval, text, text, text, bytea
);

-- horsies_enqueue_task: one send (plain, keyed, a repeat of a send, a rerun) in one statement.
--
-- Guarantee:
-- - The send writes one PENDING row that names every value, or it writes nothing. Its created_at and updated_at
--   are statement_timestamp(), the time of the send's statement: a rerun in its caller's transaction gets the
--   created_at of Python's rerun insert, not the start of that transaction. In autocommit, statement_timestamp()
--   = now().
-- - Keyed: the key reservation is claimed first (horsies_key_reservation_claim). A key that a live or recent task
--   holds with the same command is KEY_REPLAY with that task's id; with another command it is KEY_CONFLICT with the
--   owner's id. Nothing is written for either.
-- - An id that is already live is SAME_COMMAND when the stored fingerprint version, fingerprint and sent_at equal
--   the sent ones, else PAYLOAD_MISMATCH. A keyed send on a live row bound to another key is PAYLOAD_MISMATCH; on an
--   unbound row it binds its key digest to the row. A row that moved to history between the conflict and the read
--   is CONFLICT_UNVERIFIABLE.
-- - A REPEAT send (the core's send retry sends the same id again) probes history before the insert, under the task
--   advisory lock, so no move can finish between the probe and the insert: a history row answers SAME_COMMAND or
--   PAYLOAD_MISMATCH by the same comparison, never a second run. The provenance reader returns the row's
--   fingerprint version, fingerprint and sent_at from its one leaf probe, so the probe is one read. A FIRST send pays
--   nothing for this.
-- - Every outcome other than INSERTED and a SAME_COMMAND that bound the key to a live row deletes the reservation
--   that the key claim inserted, so a refusal leaves no reservation of this send. (The key claim also deletes an
--   expired TERMINAL reservation of the same key; an expired reservation already counts as absent.)
-- - The insert trigger sends task_new, the queue wake (payload 'new') and horsies_task_status.
--
-- Arguments: every value of the row; four variants, each a kind text plus its columns:
-- - p_start_kind NOW | AT (p_start_at) | AFTER_DELAY (p_start_delay_s, whole seconds >= 0): enqueued_at is
--   statement_timestamp(), the given time, or statement_timestamp() plus the delay. A slot of another kind must be
--   NULL. A send in autocommit has statement_timestamp() = NOW(); a rerun in its caller's transaction is dated by
--   its own statement, not by the start of that transaction (Python's rerun insert).
-- - p_lineage_kind FIRST_RUN | RERUN (p_rerun_of_task_id and p_rerun_root_task_id).
-- - p_key_kind UNKEYED | KEYED (p_key_digest, p_key_scope_version, p_key_window: the reservation window, exact to the
--   microsecond, more than 0 and at most 30 days; the key claim refuses another window with 22023).
-- - p_trace_kind NO_CARRIER | CARRIER (p_trace_carrier, the canonical JSON text of the core's carrier encoder, and
--   p_trace_id, 16 bytes). The core checks the carrier before the call, and sends a carrier that breaks a bound as
--   NO_CARRIER. The pair is not part of the fingerprint: a send that answers SAME_COMMAND, KEY_REPLAY or from history
--   keeps the pair of the row it found.
-- p_send_kind FIRST | REPEAT. The fingerprint version and the 32-byte fingerprint are required: a plain send always
-- carries one. Column shapes (queue name length, retention class key, priority and retry ranges, execution class)
-- are the table's CHECKs.
--
-- Locks: the key reservation row (keyed), then the task advisory lock (REPEAT only), then the task row (only when
-- the id is taken, and FOR UPDATE only for a keyed send). A move of the existing task touches only the reservation
-- of that task's own key, and that key is never the one the key claim just inserted (a task bound to that key makes
-- the claim answer KEY_REPLAY or KEY_CONFLICT before any other lock), so no cycle can form.
-- Returns one row: outcome (INSERTED, SAME_COMMAND, KEY_REPLAY, KEY_CONFLICT, PAYLOAD_MISMATCH,
-- CONFLICT_UNVERIFIABLE) and task_id (the sent id; for KEY_REPLAY and KEY_CONFLICT the id that holds the key).
-- Python: PostgresBroker.enqueue_async (core/brokers/postgres.py:2587-2675), _insert_unkeyed_enqueue (:2677-2709),
-- _insert_keyed_enqueue (:2711-2778), _bind_key_after_task_id_conflict (:2780-2859), _verify_enqueue_conflict
-- (:2861-2925), ENQUEUE_INSERT_SQL (:906-935).
-- Release line (migration 1012): p_release_line, the writer's release line, is the last argument. The function calls
-- horsies_release_line_admit_write first, before any other check or lock: a line older than the line this database
-- admits raises HR001; a newer line, or any line while the advance migrations run, raises 55H02. Nothing is written
-- then. The rest of the contract above is unchanged.
CREATE FUNCTION horsies_enqueue_task(
    p_task_id uuid,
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
    p_lineage_kind text,
    p_rerun_of_task_id uuid,
    p_rerun_root_task_id uuid,
    p_key_kind text,
    p_key_digest bytea,
    p_key_scope_version smallint,
    p_key_window interval,
    p_send_kind text,
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea,
    p_release_line integer
) RETURNS TABLE(outcome text, task_id uuid)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_enqueued_at timestamptz;
    v_keyed boolean;
    v_claim horsies_key_reservation_outcome;
    v_provenance record;
    v_outcome text;
    v_bound_digest bytea;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_enqueue_task');
    IF num_nulls(
        p_task_id, p_task_name, p_queue_name, p_priority, p_input, p_execution, p_retention_class_key,
        p_retain_rerun_input, p_max_retries, p_sent_at, p_start_kind, p_fingerprint_version, p_fingerprint,
        p_lineage_kind, p_key_kind, p_send_kind, p_trace_kind
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_enqueue_task: a required argument is NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(p_fingerprint) <> 32 OR p_fingerprint_version <= 0 THEN
        RAISE EXCEPTION 'horsies_enqueue_task: the fingerprint must be 32 bytes with a positive version'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_start_kind
        WHEN 'NOW' THEN
            IF num_nulls(p_start_at, p_start_delay_s) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start NOW takes no time and no delay'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := statement_timestamp();
        WHEN 'AT' THEN
            IF p_start_at IS NULL OR p_start_delay_s IS NOT NULL THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start AT takes a time and no delay'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := p_start_at;
        WHEN 'AFTER_DELAY' THEN
            IF p_start_delay_s IS NULL OR p_start_at IS NOT NULL OR p_start_delay_s < 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: start AFTER_DELAY takes a delay of 0 s or more and no time'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_enqueued_at := statement_timestamp() + make_interval(secs => p_start_delay_s);
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown start kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    CASE p_lineage_kind
        WHEN 'FIRST_RUN' THEN
            IF num_nulls(p_rerun_of_task_id, p_rerun_root_task_id) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a first run has no lineage'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'RERUN' THEN
            IF num_nulls(p_rerun_of_task_id, p_rerun_root_task_id) <> 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a rerun names its source and its root'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown lineage kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    CASE p_key_kind
        WHEN 'UNKEYED' THEN
            IF num_nulls(p_key_digest, p_key_scope_version, p_key_window) <> 3 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: an unkeyed send has no key values'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_keyed := FALSE;
        WHEN 'KEYED' THEN
            IF num_nulls(p_key_digest, p_key_scope_version, p_key_window) <> 0 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a keyed send names its digest, scope version and window'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
            v_keyed := TRUE;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown key kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;
    IF p_send_kind NOT IN ('FIRST', 'REPEAT') THEN
        RAISE EXCEPTION 'horsies_enqueue_task: unknown send kind'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_trace_kind
        WHEN 'NO_CARRIER' THEN
            IF num_nulls(p_trace_carrier, p_trace_id) <> 2 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a send with no carrier has no trace values'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'CARRIER' THEN
            IF num_nulls(p_trace_carrier, p_trace_id) <> 0 OR octet_length(p_trace_id) <> 16 THEN
                RAISE EXCEPTION 'horsies_enqueue_task: a send with a carrier names its text and its 16-byte trace id'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'horsies_enqueue_task: unknown trace kind'
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    -- 1. The key reservation. The claim refuses a digest that is not 32 bytes and a window outside 0..30 days.
    IF v_keyed THEN
        SELECT * INTO STRICT v_claim
        FROM horsies_key_reservation_claim(
            p_key_digest, p_key_scope_version, p_key_window,
            p_fingerprint_version, p_fingerprint, p_task_id
        );
        CASE v_claim.outcome
            WHEN 'REPLAY' THEN
                RETURN QUERY SELECT 'KEY_REPLAY'::text, v_claim.task_id;
                RETURN;
            WHEN 'CONFLICT' THEN
                RETURN QUERY SELECT 'KEY_CONFLICT'::text, v_claim.task_id;
                RETURN;
            WHEN 'APPLIED' THEN
                NULL;
        END CASE;
    END IF;

    -- 2. A repeat probes history under the task advisory lock.
    IF p_send_kind = 'REPEAT' THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF FOUND THEN
            v_outcome := CASE
                WHEN v_provenance.command_fingerprint_version = p_fingerprint_version
                     AND v_provenance.command_fingerprint = p_fingerprint
                     AND v_provenance.sent_at = p_sent_at THEN 'SAME_COMMAND'
                ELSE 'PAYLOAD_MISMATCH'
            END;
            IF v_keyed THEN
                DELETE FROM horsies_key_reservations r
                WHERE r.idempotency_key_digest = p_key_digest
                  AND r.task_id = p_task_id
                  AND r.disposition = 'LIVE';
            END IF;
            RETURN QUERY SELECT v_outcome, p_task_id;
            RETURN;
        END IF;
    END IF;

    -- 3. The insert, or the classified conflict.
    SELECT i.outcome INTO STRICT v_outcome
    FROM horsies_insert_task_rows(
        ARRAY[p_task_id], ARRAY[p_task_name], ARRAY[p_queue_name], ARRAY[p_priority], ARRAY[p_input],
        ARRAY[p_task_options], ARRAY[p_execution], ARRAY[p_retention_class_key], ARRAY[p_retain_rerun_input],
        ARRAY[p_max_retries], ARRAY[p_good_until], ARRAY[p_sent_at], ARRAY[v_enqueued_at], ARRAY[FALSE],
        ARRAY[p_fingerprint_version], ARRAY[p_fingerprint],
        ARRAY[CASE WHEN v_keyed THEN p_key_digest END], ARRAY[p_rerun_of_task_id], ARRAY[p_rerun_root_task_id],
        ARRAY[p_trace_carrier], ARRAY[p_trace_id], statement_timestamp(),
        CASE WHEN v_keyed THEN 'FOR_UPDATE' ELSE 'NONE' END
    ) AS i;

    -- 4. A keyed send on a live row of the same command binds its key; the row is locked by the read in step 3.
    IF v_keyed AND v_outcome = 'SAME_COMMAND' THEN
        SELECT t.idempotency_key_digest INTO STRICT v_bound_digest
        FROM horsies_tasks t
        WHERE t.id = p_task_id;
        IF v_bound_digest IS NULL THEN
            UPDATE horsies_tasks t
            SET idempotency_key_digest = p_key_digest
            WHERE t.id = p_task_id;
        ELSIF v_bound_digest <> p_key_digest THEN
            v_outcome := 'PAYLOAD_MISMATCH';
        END IF;
    END IF;

    -- 5. A keyed send that wrote no row and bound no key leaves no reservation.
    IF v_keyed AND v_outcome NOT IN ('INSERTED', 'SAME_COMMAND') THEN
        DELETE FROM horsies_key_reservations r
        WHERE r.idempotency_key_digest = p_key_digest
          AND r.task_id = p_task_id
          AND r.disposition = 'LIVE';
    END IF;

    RETURN QUERY SELECT v_outcome, p_task_id;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Schedule fire
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_fire_schedule(
    text, timestamp with time zone, timestamp with time zone, timestamp with time zone[], text, text, integer, text,
    text, text, integer, text, boolean, smallint, bytea
);

-- horsies_fire_schedule: fire the due slots of one schedule and move its state row, in one transaction.
--
-- Guarantee:
-- - The slot enqueue and the state move commit together or not at all, so a committed slot always has an advanced
--   state row and never fires again, also after its task finished and left horsies_tasks.
-- - Single run: the state row is locked FOR UPDATE and its next_run_at must equal p_expected_next_run_at, the value
--   that the caller computed the slots from. A second scheduler that fires the same slot waits for this statement,
--   then finds the row moved and writes nothing. No advisory lock and no second connection.
-- - Each slot's task id is horsies_schedule_slot_task_id(name, slot time) and its sent_at is the slot time, so a
--   repeated fire of one slot carries the same id, fingerprint and sent_at, and the exact-id check of
--   horsies_insert_task_rows sees the same command.
-- - Each slot row is the row of an unkeyed send: PENDING, enqueued_at, created_at and updated_at now(), no deadline,
--   no key, no lineage, the task's options, retry limit, execution class and retention class, and the command
--   fingerprint (one value for every slot of a schedule: the version-1 fingerprint leaves sent_at out).
-- - Slot outcomes are those of horsies_insert_task_rows: INSERTED; SAME_COMMAND (an earlier fire of this slot
--   committed its task); PAYLOAD_MISMATCH (the slot's id holds another command, for example after the task's
--   options changed: the slot counts as fired); CONFLICT_UNVERIFIABLE (the slot's task existed and moved to history
--   between the conflict and the read: the slot is not enqueued again and is not recorded as a run).
-- - The state row: next_run_at = p_next_run_at and updated_at = now(). When at least one slot is recorded (every
--   outcome except CONFLICT_UNVERIFIABLE), also last_run_at = now(), last_task_id = the id of the last recorded slot
--   and run_count + 1 (a fire counts once, for any number of slots).
-- - With no slots, the call only moves next_run_at: the advance of a scan that reached its bound, and the skip past
--   a slot whose enqueue the database refuses on every try (for example a CHECK violation).
-- - A database error before the commit changes nothing: the slots stay due.
-- Preconditions (22004/22023 when broken): every argument except p_task_options is non-NULL; at most 10,000 slots
-- (the largest max_catch_up_runs); the slot times strictly increase, the first is not before
-- p_expected_next_run_at, the last is before p_next_run_at and not after now(); p_next_run_at is after
-- p_expected_next_run_at. The caller computes the slots and p_next_run_at from the database time of its due read
-- (statement_timestamp()), never from a host clock, and calls this function in autocommit after that read, so a
-- due slot is never after now().
-- Lock order: the state row (horsies_schedule_state_pkey), then the inserted task rows. A conflicting task row is
-- read, not locked. No task advisory lock: nothing moves.
-- Returns: first one row whose row_kind is the call outcome: 'ADVANCED' (the slots are written and the row moved),
-- 'STATE_MISSING' (no state row; nothing written) or 'STATE_MOVED' (next_run_at differs from
-- p_expected_next_run_at; nothing written). After 'ADVANCED', one row_kind 'SLOT' row per slot in slot order, with
-- slot_at, task_id and slot_outcome.
-- Replaces (`v0.7.0` package): core/scheduler/service.py:506-732 (_check_schedule: the advisory lock at :531-536, the
-- state read, the per-slot enqueues, the state update), :938-1025 (_enqueue_scheduled_task) and :907-936
-- (_count_existing_slot_as_fired); core/scheduler/state.py:12-35 and :242-420 (update_after_run, update_next_run);
-- core/brokers/postgres.py:2587-2709 (the unkeyed enqueue) and :2861-2925 (the conflict read). One slot took 6 round
-- trips on two connections, plus 1 per extra slot and 3 per conflicting slot.
-- Release line (migration 1012): p_release_line, the writer's release line, is the last argument. The function calls
-- horsies_release_line_admit_write first, before any other check or lock: a line older than the line this database
-- admits raises HR001; a newer line, or any line while the advance migrations run, raises 55H02. Nothing is written
-- then. The rest of the contract above is unchanged.
CREATE FUNCTION horsies_fire_schedule(
    p_schedule_name text,
    p_expected_next_run_at timestamp with time zone,
    p_next_run_at timestamp with time zone,
    p_slot_ats timestamp with time zone[],
    p_task_name text,
    p_queue_name text,
    p_priority integer,
    p_input text,
    p_task_options text,
    p_execution text,
    p_max_retries integer,
    p_retention_class_key text,
    p_retain_rerun_input boolean,
    p_fingerprint_version smallint,
    p_fingerprint bytea,
    p_release_line integer
) RETURNS TABLE (
    row_kind text,
    slot_at timestamp with time zone,
    task_id uuid,
    slot_outcome text
)
    LANGUAGE plpgsql VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    c_max_slots CONSTANT integer := 10000;
    v_now timestamp with time zone := now();
    v_slot_count integer;
    v_current_next_run_at timestamp with time zone;
    v_ids uuid[] := ARRAY[]::uuid[];
    v_outcomes text[] := ARRAY[]::text[];
    v_last_recorded uuid;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_fire_schedule');
    IF num_nulls(
        p_schedule_name, p_expected_next_run_at, p_next_run_at, p_slot_ats, p_task_name, p_queue_name, p_priority,
        p_input, p_execution, p_max_retries, p_retention_class_key, p_retain_rerun_input, p_fingerprint_version,
        p_fingerprint
    ) <> 0 OR array_position(p_slot_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_fire_schedule: every argument except p_task_options is required, and no slot time '
            'is NULL'
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    v_slot_count := cardinality(p_slot_ats);
    IF v_slot_count > c_max_slots THEN
        RAISE EXCEPTION 'horsies_fire_schedule: % slots for schedule %, more than %', v_slot_count,
            p_schedule_name, c_max_slots
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_next_run_at <= p_expected_next_run_at THEN
        RAISE EXCEPTION 'horsies_fire_schedule: next run % of schedule % is not after the expected next run %',
            p_next_run_at, p_schedule_name, p_expected_next_run_at
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_slot_count > 0 AND (
        p_slot_ats[1] < p_expected_next_run_at
        OR p_slot_ats[v_slot_count] >= p_next_run_at
        OR p_slot_ats[v_slot_count] > v_now
        OR EXISTS (
            SELECT 1 FROM generate_subscripts(p_slot_ats, 1) AS i
            WHERE i > 1 AND p_slot_ats[i] <= p_slot_ats[i - 1]
        )
    ) THEN
        RAISE EXCEPTION 'horsies_fire_schedule: slot times of schedule % do not increase from the expected next run % '
            'to before the next run % and now', p_schedule_name, p_expected_next_run_at, p_next_run_at
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT s.next_run_at INTO v_current_next_run_at
    FROM horsies_schedule_state AS s
    WHERE s.schedule_name = p_schedule_name
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'STATE_MISSING'::text, NULL::timestamptz, NULL::uuid, NULL::text;
        RETURN;
    END IF;
    IF v_current_next_run_at <> p_expected_next_run_at THEN
        RETURN QUERY SELECT 'STATE_MOVED'::text, NULL::timestamptz, NULL::uuid, NULL::text;
        RETURN;
    END IF;

    IF v_slot_count > 0 THEN
        v_ids := ARRAY(
            SELECT horsies_schedule_slot_task_id(p_schedule_name, u.slot_at)
            FROM unnest(p_slot_ats) WITH ORDINALITY AS u(slot_at, position)
            ORDER BY u.position
        );
        SELECT array_agg(r.outcome ORDER BY r.ordinality) INTO v_outcomes
        FROM horsies_insert_task_rows(
            v_ids,
            array_fill(p_task_name, ARRAY[v_slot_count]),
            array_fill(p_queue_name, ARRAY[v_slot_count]),
            array_fill(p_priority, ARRAY[v_slot_count]),
            array_fill(p_input, ARRAY[v_slot_count]),
            array_fill(p_task_options, ARRAY[v_slot_count]),
            array_fill(p_execution, ARRAY[v_slot_count]),
            array_fill(p_retention_class_key, ARRAY[v_slot_count]),
            array_fill(p_retain_rerun_input, ARRAY[v_slot_count]),
            array_fill(p_max_retries, ARRAY[v_slot_count]),
            array_fill(NULL::timestamptz, ARRAY[v_slot_count]),
            p_slot_ats,
            array_fill(v_now, ARRAY[v_slot_count]),
            array_fill(FALSE, ARRAY[v_slot_count]),
            array_fill(p_fingerprint_version, ARRAY[v_slot_count]),
            array_fill(p_fingerprint, ARRAY[v_slot_count]),
            array_fill(NULL::bytea, ARRAY[v_slot_count]),
            array_fill(NULL::uuid, ARRAY[v_slot_count]),
            array_fill(NULL::uuid, ARRAY[v_slot_count]),
            -- No trace: a fire has no producer span.
            array_fill(NULL::text, ARRAY[v_slot_count]),
            array_fill(NULL::bytea, ARRAY[v_slot_count]),
            v_now,
            'NONE'
        ) AS r;
        IF cardinality(v_outcomes) IS DISTINCT FROM v_slot_count THEN
            RAISE EXCEPTION 'horsies_fire_schedule: the insert helper answered % outcomes for % slots',
                cardinality(v_outcomes), v_slot_count
                USING ERRCODE = 'internal_error';
        END IF;
        SELECT u.id INTO v_last_recorded
        FROM unnest(v_ids, v_outcomes) WITH ORDINALITY AS u(id, outcome, position)
        WHERE u.outcome <> 'CONFLICT_UNVERIFIABLE'
        ORDER BY u.position DESC
        LIMIT 1;
    END IF;

    UPDATE horsies_schedule_state AS s
    SET next_run_at = p_next_run_at,
        updated_at = v_now,
        last_run_at = CASE WHEN v_last_recorded IS NULL THEN s.last_run_at ELSE v_now END,
        last_task_id = COALESCE(v_last_recorded, s.last_task_id),
        run_count = s.run_count + CASE WHEN v_last_recorded IS NULL THEN 0 ELSE 1 END
    WHERE s.schedule_name = p_schedule_name;

    RETURN QUERY SELECT 'ADVANCED'::text, NULL::timestamptz, NULL::uuid, NULL::text;
    RETURN QUERY
    SELECT 'SLOT'::text, u.slot_at, u.id, u.outcome
    FROM unnest(p_slot_ats, v_ids, v_outcomes) WITH ORDINALITY AS u(slot_at, id, outcome, position)
    ORDER BY u.position;
END;
$$;

------------------------------------------------------------------------------------------------------------------------
-- Workflow start
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_workflow_start(
    uuid[], text[], text[], text[], integer[], text[], uuid[], integer[], integer[], timestamp with time zone, uuid[],
    integer[], text[], text[], text[], text[], integer[], text[], text[], text[], boolean[], text[], integer[], text[],
    integer[], text[], timestamp with time zone[], text[], boolean[], text[], text[], text[], uuid[], integer[], text[],
    text, text, bytea, smallint, bytea
);

-- Starts a workflow tree in one statement. Arguments: the workflow rows of the tree (the top-level row first, then
-- each child that the core pre-built for a sub-workflow root, with its parent, parent index and depth), the start
-- call time p_sent_at, every node row of the tree (dependencies, args_from and workflow_ctx_from as one JSON text per
-- node; the typed facts max_retries, execution, good_until and retention_class_key set on task nodes; the params
-- choice sub_workflow_params set on sub-workflow nodes), the failed-node records (a sub-workflow root whose child
-- could not be built: its node, and its error envelope), the trace of the start: p_trace_kind NO_CARRIER
-- (p_trace_carrier and p_trace_id NULL) or CARRIER (the canonical JSON text of the core's carrier encoder and a
-- 16-byte trace id), and the start command of the top-level row: p_command_fingerprint_version (above 0) and
-- p_command_fingerprint (32 bytes), which the core computes. Every workflow row of the tree stores the trace pair, and
-- the task rows of their nodes copy it (horsies_workflow_node_tasks_insert). Only the top-level row stores the start
-- command pair. A start that writes nothing keeps both pairs of the stored row.
-- Refused (22023), before any write: a trace pair that does not fit its kind, a start command pair that is NULL, a
-- version that is not above 0, a fingerprint that is not 32 bytes, and the refusals of horsies_workflow_tree_check.
-- Steps:
-- 1. Insert the top-level row (horsies_workflow_start_top_row). The unique key makes a second start with the same id
--    wait for the first to commit or roll back. An id that exists is a conflict: the existing row stays locked until
--    the statement's transaction ends, so the read of step 1a finds it.
--    1a. Read the name, the parent and the start command pair of the existing row (INTO STRICT: no row is a defect,
--        P0002), and return one OUTCOME row with the stored name in detail. Nothing is written. The disposition is
--        the first that applies, in this order:
--        - EXISTS: the stored version and fingerprint are the ones of this start (the same start command; the name is
--          part of it);
--        - OTHER_NAME: the stored name is another name;
--        - SUB_WORKFLOW: the row has a parent: a sub-workflow, which has no start command;
--        - FINGERPRINT_NOT_STORED: a top-level row with no start command pair (written before migration 1002);
--        - OTHER_COMMAND: a top-level row of the same name with another start command.
-- 2. The rest of the tree, depth first from the top row, as Python's start (horsies_workflow_start_tree): the node
--    rows of a workflow (a node without dependencies READY, the rest PENDING; node row ids from horsies_uuidv7();
--    downstream_subworkflow from the static graph); then its sub-workflow roots one at a time in index order, each
--    only while the workflow is RUNNING: a failed-node record makes the node FAILED with its envelope, started_at and
--    completed_at, then progression (the failure policy, promotion of its dependents, completion); a pre-built child
--    goes in (RUNNING, root id of the tree), its node goes RUNNING, linked, with started_at, and the child is started
--    the same way before the next root. A later root of a workflow that a failure paused stays READY with no child:
--    the resume builds and starts it.
-- 3. After the roots of a workflow: its parent advance when it is COMPLETED or FAILED now
--    (horsies_workflow_child_finish; a parent that ends is advanced in turn, as Python's in-session drain does); then,
--    when it is still RUNNING, its READY nodes are enqueued, with their task rows minted (horsies_workflow_promote).
--    A workflow that a failed record or an ended child paused keeps its READY nodes with no task (the pause gate).
-- 4. Return STARTED.
-- Owed work: CHILD_START rows come only from the progression of a failed record or from a sub-workflow root with
-- neither a child nor a failed record; a caller that passes failed records runs this call inside BEGIN, then
-- horsies_workflow_child_start per row, then COMMIT. Any other start is one statement in autocommit.
-- Locks: the new rows and the unique index entry of the top-level id; on a conflict, the existing top-level row only
-- (the first lock of the workflow lock order). A step that holds that row makes the conflict wait for its end.
-- Python: start_workflow_async (core/workflows/lifecycle.py:250-803) and, per sub-workflow root,
-- enqueue_subworkflow_task (core/workflows/engine.py:989-1627).
-- Release line (migration 1012): p_release_line, the writer's release line, is the last argument. The function calls
-- horsies_release_line_admit_write first, before any other check or lock: a line older than the line this database
-- admits raises HR001; a newer line, or any line while the advance migrations run, raises 55H02. Nothing is written
-- then. The rest of the contract above is unchanged.
CREATE FUNCTION horsies_workflow_start(
    p_workflow_ids uuid[],
    p_names text[],
    p_definition_keys text[],
    p_on_errors text[],
    p_output_task_indexes integer[],
    p_success_policies text[],
    p_parent_workflow_ids uuid[],
    p_parent_task_indexes integer[],
    p_depths integer[],
    p_sent_at timestamp with time zone,
    p_node_workflow_ids uuid[],
    p_node_task_indexes integer[],
    p_node_ids text[],
    p_node_task_names text[],
    p_node_inputs text[],
    p_node_queue_names text[],
    p_node_priorities integer[],
    p_node_dependencies text[],
    p_node_args_from text[],
    p_node_workflow_ctx_from text[],
    p_node_allow_failed_deps boolean[],
    p_node_join_types text[],
    p_node_min_successes integer[],
    p_node_task_options text[],
    p_node_max_retries integer[],
    p_node_executions text[],
    p_node_good_untils timestamp with time zone[],
    p_node_retention_class_keys text[],
    p_node_is_subworkflow boolean[],
    p_node_sub_workflow_names text[],
    p_node_sub_definition_keys text[],
    p_node_sub_workflow_params text[],
    p_failed_workflow_ids uuid[],
    p_failed_task_indexes integer[],
    p_failed_results text[],
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea,
    p_command_fingerprint_version smallint,
    p_command_fingerprint bytea,
    p_release_line integer
) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_top uuid := p_workflow_ids[1];
    v_stored record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_start');
    PERFORM horsies_workflow_require(p_sent_at IS NOT NULL, 'sent_at must not be NULL');
    PERFORM horsies_workflow_require(
        p_trace_kind IN ('NO_CARRIER', 'CARRIER'), 'the trace kind must be NO_CARRIER or CARRIER'
    );
    CASE p_trace_kind
        WHEN 'NO_CARRIER' THEN
            PERFORM horsies_workflow_require(
                num_nulls(p_trace_carrier, p_trace_id) = 2, 'a start with no carrier has no trace values'
            );
        WHEN 'CARRIER' THEN
            PERFORM horsies_workflow_require(
                num_nulls(p_trace_carrier, p_trace_id) = 0 AND octet_length(p_trace_id) = 16,
                'a start with a carrier names its text and its 16-byte trace id'
            );
    END CASE;
    PERFORM horsies_workflow_require(
        p_command_fingerprint_version IS NOT NULL AND p_command_fingerprint_version > 0
        AND p_command_fingerprint IS NOT NULL AND octet_length(p_command_fingerprint) = 32,
        'a top-level start names its start command: a version above 0 and a 32-byte fingerprint'
    );
    PERFORM horsies_workflow_tree_check(
        NULL, NULL, 0, p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes,
        p_success_policies, p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_node_workflow_ids,
        p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names, p_node_priorities,
        p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from, p_node_allow_failed_deps, p_node_join_types,
        p_node_min_successes, p_node_task_options, p_node_max_retries, p_node_executions, p_node_good_untils,
        p_node_retention_class_keys, p_node_is_subworkflow, p_node_sub_workflow_names, p_node_sub_definition_keys,
        p_node_sub_workflow_params, p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );

    IF NOT horsies_workflow_start_top_row(
        p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
        p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_top, p_trace_carrier, p_trace_id,
        p_command_fingerprint_version, p_command_fingerprint
    ) THEN
        -- The conflict locked the row, so it is still there.
        SELECT w.name, w.parent_workflow_id, w.command_fingerprint_version, w.command_fingerprint
        INTO STRICT v_stored
        FROM horsies_workflows w
        WHERE w.id = v_top;
        RETURN NEXT horsies_workflow_outcome_row(
            CASE
                WHEN v_stored.command_fingerprint_version = p_command_fingerprint_version
                     AND v_stored.command_fingerprint = p_command_fingerprint THEN 'EXISTS'
                WHEN v_stored.name <> p_names[1] THEN 'OTHER_NAME'
                WHEN v_stored.parent_workflow_id IS NOT NULL THEN 'SUB_WORKFLOW'
                WHEN v_stored.command_fingerprint IS NULL THEN 'FINGERPRINT_NOT_STORED'
                ELSE 'OTHER_COMMAND'
            END,
            v_top, FALSE, v_stored.name
        );
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM horsies_workflow_start_tree(
        v_top, 1, v_top,
        p_workflow_ids, p_names, p_definition_keys, p_on_errors, p_output_task_indexes, p_success_policies,
        p_parent_workflow_ids, p_parent_task_indexes, p_depths, p_sent_at, v_top, p_trace_carrier, p_trace_id,
        p_node_workflow_ids, p_node_task_indexes, p_node_ids, p_node_task_names, p_node_inputs, p_node_queue_names,
        p_node_priorities, p_node_dependencies, p_node_args_from, p_node_workflow_ctx_from,
        p_node_allow_failed_deps, p_node_join_types, p_node_min_successes, p_node_task_options, p_node_max_retries,
        p_node_executions, p_node_good_untils, p_node_retention_class_keys, p_node_is_subworkflow,
        p_node_sub_workflow_names, p_node_sub_definition_keys, p_node_sub_workflow_params,
        p_failed_workflow_ids, p_failed_task_indexes, p_failed_results
    );
    RETURN NEXT horsies_workflow_outcome_row('STARTED', v_top, FALSE, NULL);
END;
$$;

------------------------------------------------------------------------------------------------------------------------
-- Administrative cancel
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_cancel_task(
    uuid, boolean
);

-- horsies_cancel_task: the administrative cancel of one plain task.
--
-- Guarantee:
-- - A plain task that is PENDING or CLAIMED (RUNNING only when p_include_running is TRUE) moves to history as
--   CANCELLED (CANCEL_ADMIN, error code TASK_CANCELLED, 'Cancelled via monitoring API'), with no result. task_done
--   and horsies_task_status fire (the move). A later finalize of the row is a conflict.
-- - PENDING and CLAIMED: no attempt row (no attempt ran: a CLAIMED child stops at its start write with CLAIM_LOST).
-- - RUNNING: before the move, one attempt row for attempt retry_count + 1: outcome CANCELLED, will_retry FALSE,
--   started_at of the row (the terminal time when the row has none), finished_at = the terminal time of the move,
--   error code TASK_CANCELLED, error message 'Cancelled via monitoring API', no failed reason, the worker columns of
--   the row, and the phase record (version 1) of the locked row: enqueued_at, claimed_at, attempt_claims,
--   first_claimed_at, finalizing_at; recorded_by CANCEL; placed_at NULL (the cancel observed no placement);
--   last_seen_at NULL. The move archives it (attempt archive version 2; the open attempt is null) and deletes it.
--   Then the cancel notice pg_notify('horsies_task_cancel', '<task id> <claimed_at>'), with claimed_at as epoch
--   microseconds (floor, decimal integer): the claim generation of the run. PostgreSQL delivers it at commit, so a
--   cancel that rolls back sends nothing.
-- - A workflow task is refused and stays as it is, live or finished: SOURCE_STATE_CONFLICT with guard WORKFLOW_TASK
--   and its status.
-- - A live plain task in a status the caller did not permit: SOURCE_STATE_CONFLICT with its status (guard NULL).
-- - A task absent from the live table is classified from history: an earlier admin cancel is ALREADY_APPLIED
--   (status CANCELLED); another end is SOURCE_STATE_CONFLICT with guard FOREIGN_TERMINALIZATION and its status; no
--   history row is TASK_ABSENT.
-- - Every refusal and every replay writes nothing and sends no cancel notice.
-- Refused (22023): a NULL task or running choice. The attempt insert raises 23505 (unique_violation) when the
-- running attempt has a row already, which no writer leaves on a RUNNING row: nothing is written then.
-- Locks: the task advisory lock, then the whole row by id (FOR UPDATE), the row that the move takes.
-- Returns one row of the shared outcome columns; observed_status is the status the cancel saw.
-- Python 0.7.0 (`v0.7.0` package): cancel_task (monitoring/task_actions.py:326-431) and _diagnose_live_miss (:290-323),
-- horsies_cancel_locked_task (core/history/terminalization/move.py:2046-2096).
-- Release line (migration 1012): p_release_line, the writer's release line, is the last argument. The function calls
-- horsies_release_line_admit_write first, before any other check or lock: a line older than the line this database
-- admits raises HR001; a newer line, or any line while the advance migrations run, raises 55H02. Nothing is written
-- then. The rest of the contract above is unchanged.
CREATE FUNCTION horsies_cancel_task(p_task_id uuid, p_include_running boolean, p_release_line integer)
RETURNS TABLE(
    task_id uuid,
    ordinality bigint,
    outcome text,
    terminal_at timestamp with time zone,
    terminalization_kind text,
    observed_status text,
    observed_worker_id text,
    observed_claimed_at timestamp with time zone,
    guard_kind text,
    observed_guard jsonb
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_row horsies_tasks;
    v_provenance record;
    v_terminal_at timestamptz;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_cancel_task');
    IF num_nulls(p_task_id, p_include_running) <> 0 THEN
        RAISE EXCEPTION 'horsies_cancel_task: the task and the running choice are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_task_id::text, 731));
    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.is_workflow_task, t AS task
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR UPDATE;

    IF NOT FOUND THEN
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF NOT FOUND THEN
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'TASK_ABSENT'::text, NULL::timestamptz, NULL::text,
                NULL::text, NULL::text, NULL::timestamptz, NULL::text, NULL::jsonb;
            RETURN;
        END IF;
        RETURN QUERY SELECT
            p_task_id, NULL::bigint,
            CASE
                WHEN NOT v_provenance.is_workflow_task AND v_provenance.terminalization_kind = 'CANCEL_ADMIN'
                THEN 'ALREADY_APPLIED'
                ELSE 'SOURCE_STATE_CONFLICT'
            END::text,
            v_provenance.terminal_at, v_provenance.terminalization_kind::text,
            v_provenance.status::text, NULL::text, NULL::timestamptz,
            CASE
                WHEN v_provenance.is_workflow_task THEN 'WORKFLOW_TASK'
                WHEN v_provenance.terminalization_kind = 'CANCEL_ADMIN' THEN NULL
                ELSE 'FOREIGN_TERMINALIZATION'
            END::text,
            NULL::jsonb;
        RETURN;
    END IF;

    IF v_task.is_workflow_task THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, 'WORKFLOW_TASK'::text,
            NULL::jsonb;
        RETURN;
    END IF;
    IF NOT (v_task.status IN ('PENDING', 'CLAIMED') OR (p_include_running AND v_task.status = 'RUNNING')) THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::text,
            v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
        RETURN;
    END IF;

    v_terminal_at := NOW();
    v_row := v_task.task;
    IF v_row.status = 'RUNNING' THEN
        INSERT INTO horsies_task_attempts (
            task_id, attempt, outcome, will_retry, started_at, finished_at, error_code, error_message, failed_reason,
            worker_id, worker_hostname, worker_pid, worker_process_name,
            phase_record_version, enqueued_at, claimed_at, attempt_claims, first_claimed_at, placed_at,
            finalizing_at, recorded_by, last_seen_at
        )
        VALUES (
            v_row.id, v_row.retry_count + 1, 'CANCELLED', FALSE, COALESCE(v_row.started_at, v_terminal_at),
            v_terminal_at, 'TASK_CANCELLED', 'Cancelled via monitoring API', NULL,
            v_row.claimed_by_worker_id, v_row.worker_hostname, v_row.worker_pid, v_row.worker_process_name,
            -- Phase record version 1, from the locked row. The cancel observed no placement and records no last
            -- sign of life: the attempt ended at the cancel.
            1, v_row.enqueued_at, v_row.claimed_at, v_row.attempt_claims, v_row.first_claimed_at, NULL,
            v_row.finalizing_at, 'CANCEL', NULL
        );
    END IF;
    PERFORM horsies_move_task_to_history(
        v_row, 'CANCELLED', 'CANCEL_ADMIN', v_terminal_at, NULL, 'TASK_CANCELLED', 'Cancelled via monitoring API'
    );
    IF v_row.status = 'RUNNING' THEN
        PERFORM pg_notify(
            'horsies_task_cancel',
            p_task_id::text || ' ' || floor(extract(epoch FROM v_row.claimed_at) * 1000000)::bigint::text
        );
    END IF;
    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'APPLIED'::text, v_terminal_at, 'CANCEL_ADMIN'::text,
        v_task.status::text, v_task.claimed_by_worker_id::text, v_task.claimed_at, NULL::text, NULL::jsonb;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Workflow pause, resume and cancel
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_workflow_pause(uuid);

-- Pauses a RUNNING workflow and its RUNNING descendants, in one statement in autocommit. Steps: RUNNING to PAUSED
-- for the workflow (its row lock); the RUNNING descendants, level by level, locked in (depth, id) order and paused
-- (horsies_workflow_move_descendants); every CLAIMED task behind an ENQUEUED or RUNNING node of the paused tree is
-- abandoned (horsies_abandon_nodes_of_paused_workflows: PAUSE_ABANDON_WORKFLOW, task rows with SKIP LOCKED); the
-- nodes of the abandoned tasks go back to READY with no task. The status trigger sends one workflow_done per paused
-- workflow at commit; this function sends none.
-- Events (horsies_workflow_events, at now()): one WORKFLOW_PAUSED per paused workflow, the root first, then the
-- TASK_MOVED of each abandoned task (written by the move), then one NODE_READY per node that went back to READY.
-- NOT_RUNNING and NOT_FOUND write none.
-- Outcomes: PAUSED (paused_workflow_ids, the root first; abandoned_task_ids); NOT_RUNNING (observed_status; nothing
-- written); NOT_FOUND.
-- Lock order: root row, descendant rows in (depth, id) order, task rows (SKIP LOCKED), node rows, event rows.
-- Python: pause_workflow (core/workflows/lifecycle.py:886-994) with cascade_pause_to_children (:996-1030).
-- Returns: one row (outcome, observed_status, paused_workflow_ids, abandoned_task_ids).
-- Release line (migration 1012): p_release_line, the writer's release line, is the last argument. The function calls
-- horsies_release_line_admit_write first, before any other check or lock: a line older than the line this database
-- admits raises HR001; a newer line, or any line while the advance migrations run, raises 55H02. Nothing is written
-- then. The rest of the contract above is unchanged.
CREATE FUNCTION horsies_workflow_pause(p_workflow_id uuid, p_release_line integer)
    RETURNS TABLE (outcome text, observed_status text, paused_workflow_ids uuid[], abandoned_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_paused uuid[];
    v_abandoned uuid[];
    v_status text;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_pause');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_workflows w SET status = 'PAUSED', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'RUNNING';
    IF NOT FOUND THEN
        SELECT w.status INTO v_status FROM horsies_workflows w WHERE w.id = p_workflow_id;
        RETURN QUERY SELECT CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_RUNNING' END,
            v_status, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    v_paused := ARRAY[p_workflow_id] || horsies_workflow_move_descendants(p_workflow_id, 'RUNNING', 'PAUSED');
    INSERT INTO horsies_workflow_events (
        workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT p.id, nextval('horsies_workflow_event_id'), 'WORKFLOW_PAUSED', now(), NULL, NULL, NULL, NULL
    FROM unnest(v_paused) WITH ORDINALITY AS p(id, position)
    ORDER BY p.position;
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_abandoned
    FROM horsies_abandon_nodes_of_paused_workflows(v_paused) AS o
    WHERE o.outcome = 'APPLIED';
    WITH back_to_ready AS (
        UPDATE horsies_workflow_tasks n
        SET status = 'READY', task_id = NULL, started_at = NULL
        WHERE n.task_id = ANY(v_abandoned) AND n.status IN ('ENQUEUED', 'RUNNING')
        RETURNING n.id, n.workflow_id
    )
    INSERT INTO horsies_workflow_events (
        workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT back_to_ready.workflow_id, nextval('horsies_workflow_event_id'), 'NODE_READY', now(), back_to_ready.id,
           NULL, NULL, NULL
    FROM back_to_ready
    ORDER BY back_to_ready.id;
    RETURN QUERY SELECT 'PAUSED'::text, 'PAUSED'::text, v_paused, v_abandoned;
END;
$$;

DROP FUNCTION horsies_workflow_resume(uuid);

-- Resumes a PAUSED workflow and its PAUSED descendants, in the caller's transaction (BEGIN; this; owed child
-- starts; COMMIT). Steps: PAUSED to RUNNING for the workflow and, level by level in (depth, id) order, its PAUSED
-- descendants; for each resumed workflow, in (depth, id) order, promotion with its PENDING nodes as candidates and
-- its READY nodes enqueued as they are (task rows minted; child starts owed for sub-workflow nodes); then the
-- completion check of each resumed workflow, deepest first; a resumed workflow that ends advances its parent node
-- in this statement when the parent is resumed too (horsies_workflow_child_finish), else the OUTCOME row names it.
-- Events (horsies_workflow_events, at now()): one WORKFLOW_RESUMED per resumed workflow, the root first, then the
-- events of the promotions (horsies_workflow_promote). NOT_PAUSED and NOT_FOUND write none.
-- Dispositions: RESUMED; NOT_PAUSED (detail: the observed status; nothing written); NOT_FOUND.
-- The tree recovery pass after the commit is the caller's (RESUME_RECOVERY_FAILED is reported there).
-- Lock order: root row, descendant rows in (depth, id) order, event rows, node rows, new task rows.
-- Python: resume_workflow (core/workflows/lifecycle.py:1084-1263) with cascade_resume_to_children (:1265-1358).
-- Returns: the OUTCOME row (advance_child_workflow_id when the resumed workflow ended and has a parent) and the
-- owed CHILD_START and SOURCE rows.
-- Release line (migration 1012): p_release_line, the writer's release line, is the last argument. The function calls
-- horsies_release_line_admit_write first, before any other check or lock: a line older than the line this database
-- admits raises HR001; a newer line, or any line while the advance migrations run, raises 55H02. Nothing is written
-- then. The rest of the contract above is unchanged.
CREATE FUNCTION horsies_workflow_resume(p_workflow_id uuid, p_release_line integer) RETURNS SETOF horsies_workflow_step_row
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_resumed uuid[];
    v_status text;
    v_workflow record;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_resume');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    UPDATE horsies_workflows w SET status = 'RUNNING', updated_at = now()
    WHERE w.id = p_workflow_id AND w.status = 'PAUSED';
    IF NOT FOUND THEN
        SELECT w.status INTO v_status FROM horsies_workflows w WHERE w.id = p_workflow_id;
        RETURN NEXT horsies_workflow_outcome_row(
            CASE WHEN v_status IS NULL THEN 'NOT_FOUND' ELSE 'NOT_PAUSED' END, p_workflow_id, FALSE, v_status
        );
        RETURN;
    END IF;
    v_resumed := ARRAY[p_workflow_id] || horsies_workflow_move_descendants(p_workflow_id, 'PAUSED', 'RUNNING');
    INSERT INTO horsies_workflow_events (
        workflow_id, event_id, event_kind, occurred_at, workflow_node_row_id, task_id, history_class,
        terminalization_kind
    )
    SELECT p.id, nextval('horsies_workflow_event_id'), 'WORKFLOW_RESUMED', now(), NULL, NULL, NULL, NULL
    FROM unnest(v_resumed) WITH ORDINALITY AS p(id, position)
    ORDER BY p.position;

    FOR v_workflow IN
        SELECT w.id FROM horsies_workflows w WHERE w.id = ANY(v_resumed) ORDER BY w.depth, w.id
    LOOP
        RETURN QUERY SELECT * FROM horsies_workflow_promote(
            v_workflow.id,
            NULL,
            ARRAY(SELECT n.task_index FROM horsies_workflow_tasks n
                  WHERE n.workflow_id = v_workflow.id AND n.status = 'PENDING' ORDER BY n.task_index),
            ARRAY(SELECT n.task_index FROM horsies_workflow_tasks n
                  WHERE n.workflow_id = v_workflow.id AND n.status = 'READY' ORDER BY n.task_index)
        );
    END LOOP;

    -- Deepest first. A workflow of the set that is COMPLETED or FAILED here ended in this statement (each was PAUSED
    -- before it), by its own check or by a deeper child's advance: its parent node is advanced.
    FOR v_workflow IN
        SELECT w.id FROM horsies_workflows w
        WHERE w.id = ANY(v_resumed) AND w.id <> p_workflow_id
        ORDER BY w.depth DESC, w.id
    LOOP
        PERFORM horsies_workflow_try_complete(v_workflow.id);
        IF EXISTS (
            SELECT 1 FROM horsies_workflows w WHERE w.id = v_workflow.id AND w.status IN ('COMPLETED', 'FAILED')
        ) THEN
            RETURN QUERY SELECT * FROM horsies_workflow_child_finish(v_workflow.id) AS r WHERE r.row_kind <> 'OUTCOME';
        END IF;
    END LOOP;
    PERFORM horsies_workflow_try_complete(p_workflow_id);
    RETURN NEXT horsies_workflow_outcome_row('RESUMED', p_workflow_id, TRUE, NULL);
END;
$$;

DROP FUNCTION horsies_workflow_cancel(uuid);

-- Cancels a workflow tree, in one statement in autocommit. Steps: lock the root row FOR UPDATE; lock its
-- cancellable descendants (PENDING, RUNNING, PAUSED), level by level in (depth, id) order (the walk passes through
-- descendants of any status, as Python's recursive read); lock the live backing task rows of every locked workflow
-- in id order; lock their live node rows in id order; set every locked workflow CANCELLED with completed_at; cancel
-- the tasks behind ENQUEUED nodes (horsies_cancel_nodes_of_cancelled_workflow: WORKFLOW_CANCEL_WORKFLOW, moved to
-- history); SKIPPED (with completed_at) for PENDING and READY nodes, for the ENQUEUED nodes of the cancelled tasks,
-- and for ENQUEUED sub-workflow nodes with no child. A node whose task already started stays RUNNING until the task
-- ends. With the workflow rows locked first, no task can be linked to a node of the tree meanwhile, and no worker can
-- claim one of its tasks between the lock and the status change.
-- Outcomes: CANCELLED (cancelled_workflow_ids, the root first; cancelled_task_ids); NOT_CANCELLABLE
-- (observed_status: the root is terminal; nothing written); NOT_FOUND.
-- Lock order: root row, descendant rows in (depth, id) order, task rows in id order, node rows in id order.
-- Python: WorkflowHandle.cancel_async (core/models/workflow/handle.py:1588-1765), which locks each descendant in its
-- own sequence and takes the task locks in no order.
-- Returns: one row (outcome, observed_status, cancelled_workflow_ids, cancelled_task_ids).
-- Release line (migration 1012): p_release_line, the writer's release line, is the last argument. The function calls
-- horsies_release_line_admit_write first, before any other check or lock: a line older than the line this database
-- admits raises HR001; a newer line, or any line while the advance migrations run, raises 55H02. Nothing is written
-- then. The rest of the contract above is unchanged.
CREATE FUNCTION horsies_workflow_cancel(p_workflow_id uuid, p_release_line integer)
    RETURNS TABLE (outcome text, observed_status text, cancelled_workflow_ids uuid[], cancelled_task_ids uuid[])
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    c_max_levels CONSTANT integer := 33;
    v_status text;
    v_level uuid[] := ARRAY[p_workflow_id];
    v_tree uuid[] := ARRAY[p_workflow_id];
    v_locked uuid[];
    v_cancelled_tasks uuid[];
    v_levels integer := 0;
BEGIN
    PERFORM horsies_release_line_admit_write(p_release_line, 'horsies_workflow_cancel');
    PERFORM horsies_workflow_require(p_workflow_id IS NOT NULL, 'workflow id must not be NULL');
    SELECT w.status INTO v_status FROM horsies_workflows w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text, NULL::text, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    IF v_status NOT IN ('PENDING', 'RUNNING', 'PAUSED') THEN
        RETURN QUERY SELECT 'NOT_CANCELLABLE'::text, v_status, NULL::uuid[], NULL::uuid[];
        RETURN;
    END IF;
    LOOP
        v_levels := v_levels + 1;
        IF v_levels > c_max_levels THEN
            RAISE EXCEPTION 'workflow % has descendants deeper than the depth limit', p_workflow_id
                USING ERRCODE = 'data_corrupted';
        END IF;
        v_level := ARRAY(SELECT w.id FROM horsies_workflows w WHERE w.parent_workflow_id = ANY(v_level) ORDER BY w.id);
        EXIT WHEN cardinality(v_level) = 0;
        v_locked := ARRAY(
            SELECT w.id FROM horsies_workflows w
            WHERE w.id = ANY(v_level) AND w.status IN ('PENDING', 'RUNNING', 'PAUSED')
            ORDER BY w.id
            FOR UPDATE
        );
        v_tree := v_tree || v_locked;
    END LOOP;

    PERFORM 1 FROM horsies_tasks t
    JOIN horsies_workflow_tasks n ON n.task_id = t.id
    WHERE n.workflow_id = ANY(v_tree) AND n.status IN ('ENQUEUED', 'RUNNING')
    ORDER BY t.id
    FOR UPDATE OF t;
    PERFORM 1 FROM horsies_workflow_tasks n
    WHERE n.workflow_id = ANY(v_tree) AND n.status IN ('PENDING', 'READY', 'ENQUEUED', 'RUNNING')
    ORDER BY n.id
    FOR UPDATE;

    UPDATE horsies_workflows w
    SET status = 'CANCELLED', completed_at = now(), updated_at = now()
    WHERE w.id = ANY(v_tree) AND w.status IN ('PENDING', 'RUNNING', 'PAUSED');
    SELECT coalesce(array_agg(o.task_id ORDER BY o.task_id), ARRAY[]::uuid[]) INTO v_cancelled_tasks
    FROM horsies_cancel_nodes_of_cancelled_workflow(v_tree) AS o
    WHERE o.outcome = 'APPLIED';
    UPDATE horsies_workflow_tasks n
    SET status = 'SKIPPED', completed_at = now()
    WHERE n.workflow_id = ANY(v_tree)
      AND (
          n.status IN ('PENDING', 'READY')
          OR (n.status = 'ENQUEUED' AND n.task_id = ANY(v_cancelled_tasks))
          OR (n.status = 'ENQUEUED' AND n.is_subworkflow AND n.sub_workflow_id IS NULL)
      );
    RETURN QUERY SELECT 'CANCELLED'::text, 'CANCELLED'::text, v_tree, v_cancelled_tasks;
END;
$$;
