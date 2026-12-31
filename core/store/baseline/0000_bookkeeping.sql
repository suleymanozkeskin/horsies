-- Perennial baseline bookkeeping: the migration chain, the client family, the replication wait helper and the
-- installation identity.
--
-- Part of migration version 2, the baseline: the files of core/store/baseline are installed in name order in one
-- transaction with one SHA-384 checksum over their concatenated text.
--
-- Rules:
-- - No database column defaults: every insert names every value.
-- - Objects are created in the schema perennial with no schema qualifier: the installer creates the schema and sets it
--   as the search path of the install transaction.
-- - Each function binds its search path (SET search_path = perennial, pg_temp), so it reads the same objects for every
--   caller. A function that the planner inlines, or that a statement calls once per row, has no SET clause (the clause
--   stops inlining and costs a setting change per call): it names every object with the schema in its body.
-- - Plain DDL with no transaction control.

------------------------------------------------------------------------------------------------------------------------
-- Migration chain and client family
------------------------------------------------------------------------------------------------------------------------

-- The migration chain of the database: one row per applied version, written by the installer in the transaction of the
-- version, so a row exists only for a version whose text committed. The baseline is version 2; each later schema change
-- is the next version. checksum is the SHA-384 of the applied text; execution_time is the run time of the text in
-- nanoseconds. min_compatible_version is the oldest build version that still works on a database that holds this
-- row: a build whose own version is below the highest min_compatible_version of the table must stop; a build at or
-- above it may run on the newer database. The baseline writes 2: it is the first version of the chain.
CREATE TABLE perennial_migrations (
    version bigint NOT NULL,
    description text NOT NULL,
    installed_on timestamp with time zone NOT NULL,
    checksum bytea NOT NULL,
    execution_time bigint NOT NULL,
    min_compatible_version bigint NOT NULL,
    CONSTRAINT perennial_migrations_pkey PRIMARY KEY (version),
    CONSTRAINT perennial_migrations_min_compatible_range CHECK (
        min_compatible_version >= 1 AND min_compatible_version <= version
    )
);

-- The client family of the database: the client library that installed it (at most one row). A handle writes only into
-- a database of its own family. The schema installer writes the row; this file writes none.
CREATE TABLE perennial_client_family (
    only_row boolean NOT NULL,
    family text NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT perennial_client_family_pkey PRIMARY KEY (only_row),
    CONSTRAINT perennial_client_family_only_row CHECK (only_row),
    CONSTRAINT perennial_client_family_family_known CHECK (family IN ('PYTHON', 'RUST', 'TYPESCRIPT'))
);

------------------------------------------------------------------------------------------------------------------------
-- Synchronous replication wait helper
------------------------------------------------------------------------------------------------------------------------

-- perennial_commit_waits_for_replication(): forces the commit of the calling transaction to flush WAL
-- and wait for synchronous standbys even when the transaction wrote no table rows.
--
-- Writes one transactional logical decoding message with prefix 'perennial' and empty content, which
-- assigns a transaction id and emits WAL without touching any table or taking any lock.
CREATE FUNCTION perennial_commit_waits_for_replication() RETURNS void
    LANGUAGE plpgsql VOLATILE
    SET search_path = perennial, pg_temp
    AS $$
BEGIN
    PERFORM pg_logical_emit_message(true, 'perennial', ''::text);
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Database installation identity
------------------------------------------------------------------------------------------------------------------------

-- The installation identity of one Perennial database: exactly one row.
-- installation_id distinguishes one database from a restored dump copy; recorded_at is when it was
-- written (at install or at the last reset).
CREATE TABLE perennial_installation (
    only_row boolean NOT NULL,
    installation_id uuid NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT perennial_installation_pkey PRIMARY KEY (only_row),
    CONSTRAINT perennial_installation_only_row CHECK (only_row)
);

INSERT INTO perennial_installation (only_row, installation_id, recorded_at)
VALUES (true, gen_random_uuid(), statement_timestamp());

-- perennial_reset_installation(p_current uuid): replaces installation_id with a new random UUID when
-- p_current matches the stored id.
--
-- Returns one row:
-- - RESET: p_current matched; writes a new gen_random_uuid() and statement_timestamp().
-- - CURRENT_DIFFERS: p_current differed; writes nothing and returns the stored id.
-- - NOT_RECORDED: the table holds no row; writes nothing and returns NULL.
--
-- The row lock (FOR UPDATE) serializes concurrent resets so one id is reset at most once.
CREATE FUNCTION perennial_reset_installation(p_current uuid)
RETURNS TABLE(outcome text, installation_id uuid)
    LANGUAGE plpgsql VOLATILE
    SET search_path = perennial, pg_temp
    AS $$
#variable_conflict use_column
DECLARE
    v_stored uuid;
    v_new uuid;
BEGIN
    SELECT i.installation_id INTO v_stored FROM perennial_installation i WHERE i.only_row FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::uuid;
        RETURN;
    END IF;
    IF v_stored IS DISTINCT FROM p_current THEN
        RETURN QUERY SELECT 'CURRENT_DIFFERS'::text, v_stored;
        RETURN;
    END IF;
    v_new := gen_random_uuid();
    UPDATE perennial_installation i
    SET installation_id = v_new, recorded_at = statement_timestamp()
    WHERE i.only_row;
    RETURN QUERY SELECT 'RESET'::text, v_new;
END
$$;
