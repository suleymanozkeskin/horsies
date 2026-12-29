-- Migration version 2: an attempt can end with the seat end 15 END_NOT_RECORDED.
--
-- A living worker finds an attempt that the database shows as begun and that it does not hold. It ends the attempt with
-- the error code ATTEMPT_LOST_NOT_HELD_BY_WORKER and this seat end. In version 1 only a wake-up could have it.
--
-- min_compatible_version is 2: a build of version 1 cannot read the error code.
--
-- The rules and the function below keep every other word of version 1. The checksum of version 1 pins their stored
-- text, so this migration changes the stored text, and it stops when a part does not occur as often as it states.
DO $migration$
DECLARE
    v_change record;
    v_text text;
    v_times integer;
BEGIN
    FOR v_change IN
        SELECT * FROM (VALUES
            -- the seat ends of a task run end and of a superseded attempt: once in the test of all rules, once in the
            -- test of the one rule
            ('perennial_task_run_ends_row_rules', '14, 16, 19, 20,', '14, 15, 16, 19, 20,', 2),
            ('perennial_task_run_superseded_attempts_row_rules', '14, 16, 19, 21,', '14, 15, 16, 19, 21,', 2),
            -- an attempt with a requested stop ends as cancelled, and its seat end says whether the worker or the
            -- recovery wrote the end: 15 is an end of the recovery, as 10 is
            ('perennial_end_task_run_batch', 'v_end.ended_how IS DISTINCT FROM 10)',
             '(v_end.ended_how IN (10, 15)) IS NOT TRUE)', 1),
            ('perennial_end_task_run_batch', 'v_end.ended_how = 10)', 'v_end.ended_how IN (10, 15))', 1)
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
        SELECT c.conrelid::regclass AS table_name, c.conname, pg_get_constraintdef(c.oid) AS definition
        FROM pg_constraint c
        WHERE c.conname IN ('perennial_task_run_ends_ended_how_known',
                            'perennial_task_run_superseded_attempts_ended_how_known')
          AND c.conrelid IN ('perennial.perennial_task_run_ends'::regclass,
                             'perennial.perennial_task_run_superseded_attempts'::regclass)
    LOOP
        v_text := replace(v_change.definition, 'ARRAY[7,', 'ARRAY[15, 7,');
        IF v_text = v_change.definition THEN
            RAISE EXCEPTION 'migration 2: the CHECK % has another text: %', v_change.conname, v_change.definition;
        END IF;
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I, ADD CONSTRAINT %I %s',
                       v_change.table_name, v_change.conname, v_change.conname, v_text);
    END LOOP;
END
$migration$;
