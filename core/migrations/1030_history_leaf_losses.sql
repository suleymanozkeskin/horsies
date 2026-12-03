-- horsies schema migration 1030: a cataloged history or heartbeat leaf whose relation is gone is created again, and
-- the record of the loss is kept.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1030 is refused by the checksum.
--
-- A leaf relation that is dropped outside the library (DROP TABLE on the leaf) leaves its catalog row. The leaf state
-- is CATALOG_CONFLICT / CATALOG_WITHOUT_RELATION. Before this migration horsies_create_partition_leaf answered that
-- conflict and changed nothing, so the leaf stayed missing until an operator deleted the catalog row: each terminal
-- write of the class and day failed with 55H01, and a lost heartbeat leaf stopped the heartbeat leaves of the hours
-- after it.
--
-- Changes:
-- - horsies_task_history_leaf_losses: new table, one row per leaf relation that a leaf creation found gone: the facts
--   of its catalog row and the time it was found. No function of the library deletes or changes a row of it.
-- - horsies_create_partition_leaf: the state CATALOG_CONFLICT / CATALOG_WITHOUT_RELATION goes on under the same locks
--   as a creation. The call moves the catalog row to horsies_task_history_leaf_losses, creates the leaf, its catalog
--   row and its indexes, analyzes and publishes a history leaf, and answers RECREATED_AFTER_LOSS. A canonical index
--   name of the lost leaf held by another relation answers CATALOG_CONFLICT / FOREIGN_INDEX and changes nothing.
--   Every other conflict kind is answered as before. The argument list and the result are unchanged.
-- - horsies_create_history_leaf and horsies_create_heartbeat_leaf return the outcome of horsies_create_partition_leaf
--   unchanged, so RECREATED_AFTER_LOSS is an outcome of both from this migration on (leaf_name is the leaf).
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control. The comment above each object in this file is its contract from this migration on.
--
-- Locks: none on an existing table. The new table and the replaced function lock only catalog rows. The migration
-- writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Leaf losses
------------------------------------------------------------------------------------------------------------------------

-- One leaf relation that a leaf creation found gone while its catalog row recorded it as attached. The columns
-- leaf_name, class_key, lower_anchor, upper_anchor and index_schema_version are those of the catalog row;
-- leaf_created_at is its created_at (when the lost relation was created); found_at is the database clock of the
-- creation that found the relation gone and created the leaf again. The rows that the lost relation held are not
-- recovered. A leaf can be lost again after it is created again: the key is the leaf and the time it was found.
-- No foreign key: a loss record does not depend on the class row. Only leaves with an AT lower bound are created by
-- horsies_create_partition_leaf, so lower_anchor is never NULL.
CREATE TABLE horsies_task_history_leaf_losses (
    leaf_name text NOT NULL,
    class_key character varying(64) NOT NULL,
    lower_anchor timestamp with time zone NOT NULL,
    upper_anchor timestamp with time zone NOT NULL,
    index_schema_version smallint NOT NULL,
    leaf_created_at timestamp with time zone NOT NULL,
    found_at timestamp with time zone NOT NULL,
    CONSTRAINT horsies_task_history_leaf_losses_pkey PRIMARY KEY (leaf_name, found_at),
    CONSTRAINT horsies_task_history_leaf_losses_bounds_ordered CHECK (lower_anchor < upper_anchor)
);

------------------------------------------------------------------------------------------------------------------------
-- Leaf creation
------------------------------------------------------------------------------------------------------------------------

-- horsies_create_partition_leaf(...): the contract of the comment above its definition in
-- core/baseline/0008_history_maintenance_functions.sql,
-- with these changes:
-- - Steps: the state CATALOG_CONFLICT / CATALOG_WITHOUT_RELATION takes the steps of ABSENT (the leaf try-lock, the
--   state again, LOCK TABLE ONLY the parent NOWAIT, the state again). Still CATALOG_WITHOUT_RELATION under the locks,
--   and no canonical index name of the leaf taken: the catalog row is copied to horsies_task_history_leaf_losses
--   (found_at clock_timestamp()) and deleted, then the leaf is created as from ABSENT. All of it is in the
--   subtransaction: a lock that is not granted after the move rolls the move back too.
-- - New outcome RECREATED_AFTER_LOSS: as CREATED, and the old catalog row is in horsies_task_history_leaf_losses. A
--   history leaf is analyzed and the readers are republished before the call returns.
-- - CATALOG_CONFLICT / FOREIGN_INDEX also for a lost leaf whose canonical index name another relation holds: the
--   catalog row stays, no loss row is written, nothing is created.
-- - CATALOG_CONFLICT with every other conflict kind is answered as before and never repaired: it needs an operator.
-- Lock order: the leaf advisory lock; ACCESS EXCLUSIVE on the parent (create, recreate) or the leaf (repair); the loss
-- row (INSERT) and the old catalog row (DELETE) (recreate); the catalog row (INSERT; KEY SHARE on the class row); the
-- publication lock (history create and recreate).
CREATE OR REPLACE FUNCTION horsies_create_partition_leaf(p_leaf_kind text, p_class_key text, p_parent_name text, p_leaf_name text, p_lower_anchor timestamp with time zone, p_upper_anchor timestamp with time zone) RETURNS TABLE(outcome text, conflict_kind text)
    LANGUAGE plpgsql
    SET "TimeZone" TO 'UTC'
    SET lock_timeout TO '2s'
    AS $$
#variable_conflict use_column
DECLARE
    v_state record;
    v_outcome text;
    v_conflict text;
    v_lost boolean;
    v_leaf oid;
    v_index record;
    v_temporary text;
BEGIN
    SELECT * INTO STRICT v_state
    FROM horsies_history_leaf_state(p_leaf_kind, p_class_key, p_parent_name, p_leaf_name, 'AT', p_lower_anchor,
                                    p_upper_anchor);
    IF v_state.state NOT IN ('ABSENT', 'INDEX_DAMAGED')
       AND v_state.conflict_kind IS DISTINCT FROM 'CATALOG_WITHOUT_RELATION' THEN
        RETURN QUERY SELECT CASE v_state.state WHEN 'CONFORMANT' THEN 'ALREADY_CONFORMANT' ELSE v_state.state END,
            v_state.conflict_kind;
        RETURN;
    END IF;
    IF NOT pg_try_advisory_xact_lock(horsies_task_history_leaf_lock_key(p_class_key, p_lower_anchor)) THEN
        RETURN QUERY SELECT 'BUSY'::text, NULL::text;
        RETURN;
    END IF;

    BEGIN
        SELECT * INTO STRICT v_state
        FROM horsies_history_leaf_state(p_leaf_kind, p_class_key, p_parent_name, p_leaf_name, 'AT', p_lower_anchor,
                                        p_upper_anchor);
        IF v_state.state = 'ABSENT' OR v_state.conflict_kind IS NOT DISTINCT FROM 'CATALOG_WITHOUT_RELATION' THEN
            EXECUTE format('LOCK TABLE ONLY %I IN ACCESS EXCLUSIVE MODE NOWAIT', p_parent_name);
        ELSIF v_state.state = 'INDEX_DAMAGED' THEN
            EXECUTE format('LOCK TABLE ONLY %I IN ACCESS EXCLUSIVE MODE NOWAIT', p_leaf_name);
        END IF;
        SELECT * INTO STRICT v_state
        FROM horsies_history_leaf_state(p_leaf_kind, p_class_key, p_parent_name, p_leaf_name, 'AT', p_lower_anchor,
                                        p_upper_anchor);
        -- The relation is gone, so each canonical index name that a relation holds belongs to another relation: the
        -- index loop below could not create the index. Such a leaf is a conflict and stays as it is.
        v_lost := v_state.conflict_kind IS NOT DISTINCT FROM 'CATALOG_WITHOUT_RELATION'
            AND NOT EXISTS (
                SELECT 1 FROM horsies_history_leaf_indexes(p_leaf_kind, p_leaf_name) AS i WHERE i.holder <> 'NONE'
            );

        CASE
            WHEN v_state.state = 'ABSENT' OR v_lost THEN
                IF v_lost THEN
                    INSERT INTO horsies_task_history_leaf_losses (
                        leaf_name, class_key, lower_anchor, upper_anchor, index_schema_version, leaf_created_at,
                        found_at
                    )
                    SELECT c.leaf_name, c.class_key, c.lower_anchor, c.upper_anchor, c.index_schema_version,
                        c.created_at, clock_timestamp()
                    FROM horsies_task_history_leaf_catalog AS c
                    WHERE c.leaf_name = p_leaf_name;
                    DELETE FROM horsies_task_history_leaf_catalog AS c WHERE c.leaf_name = p_leaf_name;
                END IF;
                EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)',
                               p_leaf_name, p_parent_name, p_lower_anchor, p_upper_anchor);
                INSERT INTO horsies_task_history_leaf_catalog (
                    leaf_name, class_key, lower_bound_kind, lower_anchor, upper_anchor, index_schema_version,
                    created_at, detached_at, dropped_at
                ) VALUES (
                    p_leaf_name, p_class_key, 'AT', p_lower_anchor, p_upper_anchor, 1, statement_timestamp(), NULL,
                    NULL
                );
                v_outcome := CASE WHEN v_lost THEN 'RECREATED_AFTER_LOSS' ELSE 'CREATED' END;
            WHEN v_state.state = 'INDEX_DAMAGED' THEN
                v_outcome := 'INDEX_REPAIRED';
            WHEN v_state.state = 'CONFORMANT' THEN
                v_outcome := 'ALREADY_CONFORMANT';
            WHEN v_state.conflict_kind = 'CATALOG_WITHOUT_RELATION' THEN
                v_outcome := 'CATALOG_CONFLICT';
                v_conflict := 'FOREIGN_INDEX';
            ELSE
                v_outcome := v_state.state;
                v_conflict := v_state.conflict_kind;
        END CASE;

        IF v_outcome IN ('CREATED', 'RECREATED_AFTER_LOSS', 'INDEX_REPAIRED') THEN
            v_leaf := to_regclass(quote_ident(p_leaf_name))::oid;
            FOR v_index IN
                SELECT i.index_name, i.index_columns, i.holder
                FROM horsies_history_leaf_indexes(p_leaf_kind, p_leaf_name) AS i
                WHERE NOT i.conformant
            LOOP
                IF v_index.holder <> 'NONE' THEN
                    -- The state read under the leaf lock found this name on the leaf. The rename locks the index by
                    -- name and pins it; the drop then removes exactly that relation.
                    v_temporary := 'horsies_index_repair_' || replace(gen_random_uuid()::text, '-', '');
                    EXECUTE format('ALTER INDEX %I RENAME TO %I', v_index.index_name, v_temporary);
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_index AS x
                        WHERE x.indexrelid = to_regclass(quote_ident(v_temporary)) AND x.indrelid = v_leaf
                    ) THEN
                        RAISE EXCEPTION 'index name % of leaf % belongs to another relation (changed during this call)',
                            v_index.index_name, p_leaf_name;
                    END IF;
                    EXECUTE format('DROP INDEX %I', v_temporary);
                END IF;
                EXECUTE format('CREATE INDEX %I ON %I USING btree %s', v_index.index_name, p_leaf_name,
                               v_index.index_columns);
            END LOOP;
            IF p_leaf_kind = 'HISTORY' THEN
                EXECUTE format('ANALYZE %I', p_leaf_name);
            END IF;
            IF v_outcome IN ('CREATED', 'RECREATED_AFTER_LOSS') AND p_leaf_kind = 'HISTORY' THEN
                PERFORM 1 FROM horsies_publish_history_readers();
            END IF;
        END IF;
    EXCEPTION WHEN lock_not_available THEN
        v_outcome := 'BUSY';
        v_conflict := NULL;
    END;
    RETURN QUERY SELECT v_outcome, v_conflict;
END
$$;
