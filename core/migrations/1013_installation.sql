-- horsies schema migration 1013: the installation id of the database.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1013 is refused by the checksum.
--
-- The installation id names one horsies database. A statement that runs in a caller's transaction compares it with
-- the id that the caller's handle read, so the statement proves that it runs on the database of that handle. The id
-- replicates with the table, so a promoted standby keeps it. Two databases restored from one dump share the id; the
-- operator gives the copy a new id with horsies_reset_installation.
--
-- Changes:
-- - horsies_installation: new table, one row. This migration writes the row with an id from gen_random_uuid(). No
--   later migration changes the id: only horsies_reset_installation does.
-- - horsies_reset_installation: new. Replaces the id with a new one when the caller names the stored id.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above the
-- function is its contract.
--
-- Locks: none on an existing table. CREATE TABLE and CREATE FUNCTION lock only their own catalog rows. The migration
-- writes one row (the installation).

------------------------------------------------------------------------------------------------------------------------
-- The installation
------------------------------------------------------------------------------------------------------------------------

-- The installation of the database: one row (the horsies_client_family pattern). installation_id is the id of the
-- database; recorded_at is the time the id was written (by this migration, or by the last reset).
CREATE TABLE horsies_installation (
    only_row boolean NOT NULL,
    installation_id uuid NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT horsies_installation_pkey PRIMARY KEY (only_row),
    CONSTRAINT horsies_installation_only_row CHECK (only_row)
);

INSERT INTO horsies_installation (only_row, installation_id, recorded_at)
VALUES (true, gen_random_uuid(), statement_timestamp());

-- horsies_reset_installation(p_current uuid): gives the database a new installation id when p_current is the stored
-- id.
--
-- Guarantee: returns one row, with one outcome:
-- - RESET: the stored id was p_current. The row now holds a new id from gen_random_uuid() and recorded_at is the
--   statement time. installation_id is the new id.
-- - CURRENT_DIFFERS: the stored id is not p_current. Nothing is written. installation_id is the stored id.
-- - NOT_RECORDED: the table holds no row (the row was deleted outside horsies). Nothing is written. installation_id is
--   NULL.
-- A repeat with the same p_current after a RESET answers CURRENT_DIFFERS, so one id is reset at most once.
--
-- The row lock (FOR UPDATE) orders two resets: the second reads the id that the first wrote.
-- Does not: change any other table, end any session, or tell a running process. A process keeps the id that its
-- handle read until it restarts.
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
