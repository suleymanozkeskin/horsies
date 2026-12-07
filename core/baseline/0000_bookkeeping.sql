-- horsies 0.9.0 baseline bookkeeping, cluster identity, release-line fence, and replication wait helper.
--
-- Part of migration version 1000: installed in name order together with 0001_schema.sql,
-- 0002_compact_checks.sql, and 0003_bookkeeping_helpers.sql in one transaction with one SHA-384 checksum.
--
-- Rules:
-- - No database column defaults: every insert names every value.
-- - Objects are created in the current schema (no schema qualifier).
-- - Plain DDL with no transaction control.

------------------------------------------------------------------------------------------------------------------------
-- Migration bookkeeping, schema version guard, and client family
------------------------------------------------------------------------------------------------------------------------

-- Migration bookkeeping owned by horsies. The baseline is migration version 1000.
CREATE TABLE horsies_migrations (
    version bigint NOT NULL,
    description text NOT NULL,
    installed_on timestamp with time zone NOT NULL,
    success boolean NOT NULL,
    checksum bytea NOT NULL,
    execution_time bigint NOT NULL,
    CONSTRAINT horsies_migrations_pkey PRIMARY KEY (version)
);

-- Guard row for older 0.x clients that check COALESCE(MAX(version), 0) from horsies_schema_version.
CREATE TABLE horsies_schema_version (
    version integer NOT NULL,
    applied_at timestamp with time zone NOT NULL,
    CONSTRAINT horsies_schema_version_pkey PRIMARY KEY (version)
);

INSERT INTO horsies_schema_version (version, applied_at)
VALUES (1000, statement_timestamp());

-- Client family record: the client library that installed the database (at most one row).
-- The schema installer writes the row; this file writes none.
CREATE TABLE horsies_client_family (
    only_row boolean NOT NULL,
    family text NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT horsies_client_family_pkey PRIMARY KEY (only_row),
    CONSTRAINT horsies_client_family_only_row CHECK (only_row),
    CONSTRAINT horsies_client_family_family_known CHECK (family IN ('PYTHON', 'RUST', 'TYPESCRIPT'))
);

------------------------------------------------------------------------------------------------------------------------
-- Synchronous replication wait helper
------------------------------------------------------------------------------------------------------------------------

-- horsies_commit_waits_for_replication(): forces the commit of the calling transaction to flush WAL
-- and wait for synchronous standbys even when the transaction wrote no table rows.
--
-- Writes one transactional logical decoding message with prefix 'horsies' and empty content, which
-- assigns a transaction id and emits WAL without touching any table or taking any lock.
CREATE FUNCTION horsies_commit_waits_for_replication() RETURNS void
    LANGUAGE plpgsql VOLATILE
    AS $$
BEGIN
    PERFORM pg_logical_emit_message(true, 'horsies', ''::text);
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Database installation identity
------------------------------------------------------------------------------------------------------------------------

-- The installation identity of one horsies database: exactly one row.
-- installation_id distinguishes one database from a restored dump copy; recorded_at is when it was
-- written (at install or at the last reset).
CREATE TABLE horsies_installation (
    only_row boolean NOT NULL,
    installation_id uuid NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT horsies_installation_pkey PRIMARY KEY (only_row),
    CONSTRAINT horsies_installation_only_row CHECK (only_row)
);

INSERT INTO horsies_installation (only_row, installation_id, recorded_at)
VALUES (true, gen_random_uuid(), statement_timestamp());

-- horsies_reset_installation(p_current uuid): replaces installation_id with a new random UUID when
-- p_current matches the stored id.
--
-- Returns one row:
-- - RESET: p_current matched; writes a new gen_random_uuid() and statement_timestamp().
-- - CURRENT_DIFFERS: p_current differed; writes nothing and returns the stored id.
-- - NOT_RECORDED: the table holds no row; writes nothing and returns NULL.
--
-- The row lock (FOR UPDATE) serializes concurrent resets so one id is reset at most once.
CREATE FUNCTION horsies_reset_installation(p_current uuid)
RETURNS TABLE(outcome text, installation_id uuid)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_stored uuid;
    v_new uuid;
BEGIN
    SELECT i.installation_id INTO v_stored FROM horsies_installation i WHERE i.only_row FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::uuid;
        RETURN;
    END IF;
    IF v_stored IS DISTINCT FROM p_current THEN
        RETURN QUERY SELECT 'CURRENT_DIFFERS'::text, v_stored;
        RETURN;
    END IF;
    v_new := gen_random_uuid();
    UPDATE horsies_installation i
    SET installation_id = v_new, recorded_at = statement_timestamp()
    WHERE i.only_row;
    RETURN QUERY SELECT 'RESET'::text, v_new;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Release line and write fence
------------------------------------------------------------------------------------------------------------------------

-- The release line of the database: at most one row.
-- - SETTLED: settled_line is admitted; target_line, requested_at, requested_by, migrating_at,
--   holder_free_seen_at, and failure columns are NULL.
-- - ADVANCE_REQUESTED: an advance to target_line (> settled_line) is requested; writers of
--   settled_line remain admitted while workers drain. holder_free_seen_at records the first read
--   that found no live advance holder.
-- - MIGRATING: advance migrations are running; no line is admitted for writes. migration_failed_*
--   records a permanent migration failure if one occurred (all four columns or none).
--
-- This file writes no row; the installer calls horsies_settle_first_line(line) in the install
-- transaction so the first settled line and write fence commit with the schema.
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
    holder_free_seen_at timestamp with time zone,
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
    CONSTRAINT horsies_release_line_advance_records CHECK (
        holder_free_seen_at IS NULL OR state = 'ADVANCE_REQUESTED'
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

-- horsies_release_line_advance_key(): session advisory lock key held by a running advance command.
CREATE FUNCTION horsies_release_line_advance_key() RETURNS bigint
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT hashtextextended('horsies-release-line-advance', 0) $$;

-- horsies_release_line_fence_answer(p_line): internal constant-body answer function replaced under
-- ACCESS EXCLUSIVE on horsies_release_line during settle and begin-migration transitions.
-- Before the first settle, every line answers LINE_NOT_YET_ADVANCED.
CREATE FUNCTION horsies_release_line_fence_answer(p_line integer) RETURNS text
    LANGUAGE plpgsql VOLATILE
    AS $$
BEGIN
    RETURN 'LINE_NOT_YET_ADVANCED';
END
$$;

-- horsies_release_line_fence_stage(): internal constant-body stage function replaced atomically
-- with horsies_release_line_fence_answer so REPEATABLE READ callers see the stage matching their
-- fence answer regardless of snapshot age. Before the first settle, returns no row.
CREATE FUNCTION horsies_release_line_fence_stage()
RETURNS TABLE(state text, settled_line integer, target_line integer)
    LANGUAGE plpgsql VOLATILE
    AS $$
BEGIN
    RETURN;
END
$$;

-- horsies_release_line_fence_admitting(p_line): internal helper replacing the fence bodies so that
-- only p_line is admitted.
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

-- horsies_release_line_fence_migrating(p_from_line, p_to_line): internal helper replacing the fence
-- bodies so that no line is admitted while migrating from p_from_line to p_to_line.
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

-- horsies_release_line_fence(p_line): checks whether a writer of release line p_line is admitted.
-- Takes ACCESS SHARE on horsies_release_line before reading the catalog-backed answer function so
-- even REPEATABLE READ / SERIALIZABLE transactions with warm prepared statements observe committed
-- transitions, and transitions wait until active fence callers finish.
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

-- horsies_release_line_admit_write(p_line, p_writer): returns when admitted, else raises HR001
-- (LINE_ADVANCED) or 55H02 (LINE_NOT_YET_ADVANCED).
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

-- horsies_release_line_state(): returns the stored release line row plus advance_holder ('LIVE' if
-- any session holds horsies_release_line_advance_key(), else 'ABANDONED'). Returns no row if unset.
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

-- horsies_release_line_stage(): returns state, settled_line, and target_line without reading pg_locks.
CREATE FUNCTION horsies_release_line_stage()
RETURNS TABLE(state text, settled_line integer, target_line integer)
    LANGUAGE sql STABLE
    AS $$
SELECT r.state, r.settled_line, r.target_line
FROM horsies_release_line r
WHERE r.only_row
$$;

-- horsies_release_line_records(): returns abandonment and migration-failure records from the stored row.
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

-- horsies_settle_first_line(p_line): records the initial SETTLED row and updates the write fence.
-- Answers SETTLED when inserted, or LINE_RECORDED when a row already exists (waiting for replication).
CREATE FUNCTION horsies_settle_first_line(p_line integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_line IS NULL OR p_line < 1 OR p_line > 65535 THEN
        RAISE EXCEPTION 'horsies_settle_first_line: the release line must be 1 to 65535, got %', p_line
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_release_line r WHERE r.only_row) THEN
        PERFORM horsies_commit_waits_for_replication();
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

-- horsies_request_line_advance(p_from_line, p_to_line, p_requested_by): transitions SETTLED at
-- p_from_line to ADVANCE_REQUESTED to p_to_line, or clears holder_free_seen_at when already requested.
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
        IF v_line.holder_free_seen_at IS NOT NULL THEN
            UPDATE horsies_release_line r SET holder_free_seen_at = NULL WHERE r.only_row;
        END IF;
        RETURN QUERY SELECT 'ALREADY_REQUESTED'::text, v_line.state, v_line.settled_line, v_line.target_line;
    ELSE
        RETURN QUERY SELECT 'NOT_SETTLED_AT_FROM'::text, v_line.state, v_line.settled_line, v_line.target_line;
    END IF;
END
$$;

-- horsies_settle_line_advance(p_to_line): settles MIGRATING to p_to_line, clears any recorded
-- failure, and switches the write fence to admit p_to_line. Requires a bounded lock_timeout.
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

-- horsies_withdraw_line_advance(p_expected_to_line): immediately withdraws an abandoned
-- ADVANCE_REQUESTED to p_expected_to_line when no session holds the advance holder lock.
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

-- horsies_withdraw_abandoned_line_advance(p_expected_to_line, p_grace_ms): records the first time
-- an advance request is observed without a holder, and withdraws it once p_grace_ms has elapsed.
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

-- horsies_record_line_migration_failure(p_to_line, p_version, p_sqlstate, p_failure): records a
-- permanent server refusal of an advance migration while MIGRATING to p_to_line.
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
