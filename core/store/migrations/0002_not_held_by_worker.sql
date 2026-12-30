-- Migration version 2: the seat end 31 NOT_HELD_BY_WORKER, for an attempt and for a wake-up.
--
-- A living worker finds an attempt or a wake-up that the database shows as begun by it and that it does not hold. It
-- ends the attempt with this seat end and the error code ATTEMPT_LOST_NOT_HELD_BY_WORKER, and the wake-up with this seat
-- end. An inline step that was lost in such a wake-up gets the same error code.
--
-- min_compatible_version is 2: a build of version 1 can read neither the seat end nor the error code.
--
-- The first part makes each id range whole: every leaf of a range that is not dropped is attached. A change of a
-- partitioned table does not reach a detached leaf, and it skips a leaf with a pending detach with no error. A row of
-- such a leaf is not seen through its table either. So this part stands before every change of a table and before every
-- statement that reads or writes rows.
--
-- The rules and the function below keep every other word of version 1. The checksum of version 1 pins their stored
-- text, so this migration changes the stored text, and it stops when a part does not occur as often as it states.

-- Retention takes the leaves of a range off one by one (state 3), and a pass can end between two of them. Each such
-- range opens again, as the retention pass opens a range in which it finds live work. The next retention pass closes the
-- range and drops it. No history is deleted here.
DO $migration$
DECLARE
    v_leaf record;
    v_not_attached text;
BEGIN
    PERFORM FROM perennial.perennial_partition_ranges WHERE state = 3 ORDER BY range_id FOR UPDATE;

    FOR v_leaf IN
        SELECT fact.relname || '_c' || r.retention_class_id AS class_partition, leaf.relname AS leaf_name,
               r.lower_id, r.upper_id, i.inhrelid IS NOT NULL AS detach_pending
        FROM perennial.perennial_partition_ranges r
        CROSS JOIN pg_partitioned_table fact_table
        JOIN pg_class fact
          ON fact.oid = fact_table.partrelid AND fact.relnamespace = 'perennial'::regnamespace
         AND NOT fact.relispartition
        JOIN pg_class leaf
          ON leaf.relnamespace = fact.relnamespace
         AND leaf.relname = fact.relname || '_c' || r.retention_class_id || '_'
                            || to_char(perennial.perennial_uuid_time(r.lower_id) AT TIME ZONE 'UTC', 'YYYYMMDD')
        LEFT JOIN pg_inherits i ON i.inhrelid = leaf.oid
        WHERE r.state <> 4 AND fact_table.partstrat = 'l' AND (i.inhrelid IS NULL OR i.inhdetachpending)
        ORDER BY r.range_id, leaf.relname
    LOOP
        IF v_leaf.detach_pending THEN
            EXECUTE format('ALTER TABLE perennial.%I DETACH PARTITION perennial.%I FINALIZE',
                           v_leaf.class_partition, v_leaf.leaf_name);
        END IF;
        EXECUTE format('ALTER TABLE perennial.%I ATTACH PARTITION perennial.%I FOR VALUES FROM (%L) TO (%L)',
                       v_leaf.class_partition, v_leaf.leaf_name, v_leaf.lower_id, v_leaf.upper_id);
    END LOOP;

    UPDATE perennial.perennial_partition_ranges
    SET state = CASE WHEN purged_at IS NULL THEN 1 ELSE 5 END, closed_at = NULL
    WHERE state = 3;

    -- A partition that no range names, as one of a class that keeps its runs for ever, is not attached above.
    SELECT string_agg(part.relname, ', ' ORDER BY part.relname) INTO v_not_attached
    FROM pg_partitioned_table fact_table
    JOIN pg_class fact
      ON fact.oid = fact_table.partrelid AND fact.relnamespace = 'perennial'::regnamespace AND NOT fact.relispartition
    JOIN pg_class part
      ON part.relnamespace = fact.relnamespace AND part.relkind IN ('r', 'p')
     AND part.relname ~ ('^' || fact.relname || '_c[0-9]+(_[0-9]{8})?$')
    LEFT JOIN pg_inherits i ON i.inhrelid = part.oid
    WHERE fact_table.partstrat = 'l' AND (i.inhrelid IS NULL OR i.inhdetachpending);
    IF v_not_attached IS NOT NULL THEN
        RAISE EXCEPTION 'migration 2: these partitions are not attached to their table: %. Attach each one again, or '
            'drop it, and start the migration again', v_not_attached;
    END IF;
END
$migration$;

DO $migration$
DECLARE
    v_change record;
    v_text text;
    v_times integer;
BEGIN
    FOR v_change IN
        SELECT * FROM (VALUES
            -- the seat ends of a task run end, a superseded attempt and a wake-up: once in the test of all rules, once
            -- in the test of the one rule
            ('perennial_task_run_ends_row_rules', '24, 25, 27))', '24, 25, 27, 31))', 2),
            ('perennial_task_run_superseded_attempts_row_rules', '24, 25, 27))', '24, 25, 27, 31))', 2),
            ('perennial_workflow_run_wake_ups_row_rules', '28, 29, 30))', '28, 29, 30, 31))', 2),
            -- an attempt with a requested stop ends as cancelled, and its seat end says whether the worker or the
            -- recovery wrote the end: 31 is an end of the recovery, as 10 is
            ('perennial_end_task_run_batch', 'v_end.ended_how IS DISTINCT FROM 10)',
             '(v_end.ended_how IN (10, 31)) IS NOT TRUE)', 1),
            ('perennial_end_task_run_batch', 'v_end.ended_how = 10)', 'v_end.ended_how IN (10, 31))', 1)
        ) AS change(function_name, old_part, new_part, times)
    LOOP
        SELECT pg_get_functiondef(p.oid) INTO v_text
        FROM pg_proc p
        WHERE p.pronamespace = 'perennial'::regnamespace AND p.proname = v_change.function_name;
        -- The readable form of the schema has no row rule functions: its tables have the CHECKs that change below.
        CONTINUE WHEN v_text IS NULL AND v_change.function_name LIKE '%\_row\_rules';
        v_times := (length(v_text) - length(replace(v_text, v_change.old_part, ''))) / length(v_change.old_part);
        IF v_times IS DISTINCT FROM v_change.times THEN
            RAISE EXCEPTION 'migration 2: perennial.% holds the text "%" % times, not %',
                v_change.function_name, v_change.old_part, coalesce(v_times, 0), v_change.times;
        END IF;
        EXECUTE replace(v_text, v_change.old_part, v_change.new_part);
    END LOOP;

    FOR v_change IN
        SELECT c.conrelid::regclass AS table_name, c.conname, pg_get_constraintdef(c.oid) AS definition,
               change.old_part, change.new_part
        FROM (VALUES
            ('perennial.perennial_task_run_ends', 'perennial_task_run_ends_ended_how_known',
             'ARRAY[7,', 'ARRAY[31, 7,'),
            ('perennial.perennial_task_run_superseded_attempts',
             'perennial_task_run_superseded_attempts_ended_how_known', 'ARRAY[7,', 'ARRAY[31, 7,'),
            ('perennial.perennial_workflow_run_wake_ups', 'perennial_workflow_run_wake_ups_how_known',
             'ARRAY[21,', 'ARRAY[31, 21,')
        ) AS change(table_name, conname, old_part, new_part)
        JOIN pg_constraint c ON c.conrelid = change.table_name::regclass AND c.conname = change.conname
    LOOP
        v_text := replace(v_change.definition, v_change.old_part, v_change.new_part);
        IF v_text = v_change.definition THEN
            RAISE EXCEPTION 'migration 2: the CHECK % has another text: %', v_change.conname, v_change.definition;
        END IF;
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I, ADD CONSTRAINT %I %s',
                       v_change.table_name, v_change.conname, v_change.conname, v_text);
    END LOOP;
END
$migration$;
