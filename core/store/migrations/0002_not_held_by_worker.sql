-- Migration version 2, in two parts: the seat end 31 NOT_HELD_BY_WORKER, for an attempt and for a wake-up, and the
-- stored count of the open steps of a run without the step whose inline attempt is live.
--
-- Part 1. A living worker finds an attempt or a wake-up that the database shows as begun by it and that it does not hold. It
-- ends the attempt with this seat end and the error code ATTEMPT_LOST_NOT_HELD_BY_WORKER, and the wake-up with this seat
-- end. An inline step that was lost in such a wake-up gets the same error code.
--
-- min_compatible_version is 2: a build of version 1 can read neither the seat end nor the error code, and it counts
-- the open steps in another way (part 2).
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

-- Part 2. perennial_workflow_runs.open_steps counts the open steps that have no live inline attempt. A reader adds the
-- step with a live attempt from its step row. Version 1 counted that step too. A worker of version 1 that was killed in
-- an inline step leaves such a run, and without this statement its count would stay one too high for good.
-- A live attempt is on the last step of its run: a durable function makes one call after the other.
UPDATE perennial_workflow_runs AS run
SET open_steps = run.open_steps - 1
WHERE run.ended_at IS NULL
  AND (
      SELECT step.inline_attempt_claim_generation
      FROM perennial_workflow_run_steps AS step
      WHERE step.workflow_run_id = run.id
        AND step.retention_class_id = run.retention_class_id
      ORDER BY step.step_seq DESC
      LIMIT 1
  ) IS NOT NULL;
