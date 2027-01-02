-- DDL check of Written by
-- from ddl_check_v56.sql, ddl_check_v57_partl.sql and ddl_check_v57_partw.sql. What changes in parts A to K and
-- W: see the docstring of (the registry foreign keys and their seed rows; the codes with no gap,
-- by the code map; the attempt queue and the wake-up queue; the removed columns and tables shown by REFUSE
-- undefined_column or undefined_table; the cases whose expected result changes, named ''; part L; the rows
-- of part W). The name of a case that predates keeps the code numbers in its text; its SQL holds the
-- code.
-- ddl_check_v56.sql: written by from
-- DDL check of Written by from
-- ddl_check_v55.sql, ddl_check_v56_partk.sql and ddl_check_v56_partw.sql. What changes in parts A to J and W:
-- - Every insert of a table whose columns changes names its columns: an idempotency key has two windows
-- and an end kind (the positional window becomes replays_for and refuses_others_for, the released form;
-- an ended key ended completed), an inbox item has fact_kind, a signal has
-- payload_digest, a schedule definition has request_digest, a task run deadline has its scope (
-- 2, the released deadline), a key text and a match key text are bytea, the run helpers name no removed
-- end request column and the step helpers no names_end_request, the end waiter tables are the change waiter
-- tables.
-- - A case whose expected result, constraint or input changes in is rewritten, and its name starts with
-- ''. A case of a removed mechanism shows the removal: a write of a removed column or table (REFUSE
-- undefined_column, REFUSE undefined_table) or a retired code refused by its CHECK.
-- - Part K (ddl_check_v56_partk.sql) is inserted before the summary, and the summary counts it.
-- - Part W keeps the rows that still exist and adds the rows of (ddl_check_v56_partw.sql), each printed as one
-- DDLWIDTH line.
-- ddl_check_v55.sql: written by from
-- DDL check of Written by from
-- ddl_check_v54.sql, ddl_check_v55_partj.sql and ddl_check_v55_partw.sql. What changes in parts A to I and W:
-- - Every positional insert of a table whose columns changes has its width: a retention class names its
-- leaf width, an inbox item names other_run_id, a cluster settings row names batches_at_once where
-- the removed schedule_fire_record_days stood.
-- - The run helpers name the fire facts of origin 2; their new parameters stand at the end, so every call stays.
-- - A case whose expected result, constraint or input changes in is rewritten, and its name starts with
-- ''. A case of a removed mechanism shows the removal: a write of the removed fire record table (REFUSE
-- undefined_table) or of the removed window column (REFUSE undefined_column).
-- - Part J (ddl_check_v55_partj.sql) is inserted before the summary, and the summary counts it.
-- - Part W keeps the rows that still exist, shows the removal of the two fire record rows, and adds the rows of
-- (ddl_check_v55_partw.sql), each printed as one DDLWIDTH line.
-- ddl_check_v54.sql: written by from
-- DDL check of Written by from
-- ddl_check_v53.sql and ddl_check_v54_parti.sql. What changes in parts A to H and in part W:
-- - Every helper that names a table whose columns changes names every column of its table: a new nullable
-- column as NULL, or as the value a case needs (every workflow run has its due time, an ended run has its end
-- position, a received end request has its rank, a wait of kind 13 or 14 says whether it names the end
-- request). Their parameters stay, so every call stays: the parameters of the cancel request set the end
-- request facts; a parameter of a removed column (the bounded start counts, the hook deadline list)
-- names that column in the insert, so a case that gives it shows the removal.
-- - Every other column-list insert and every positional insert has its columns: task run ends (task_name_id,
-- origin), workflow versions, task names (run_limit_id,
-- run_limit_scope), cluster settings, workers (drain_requested_at, drain_command_id;
-- ), operator commands, progress, task runs and queue entries (the
-- limit facts, the sender).
-- - The constraint perennial_workflow_runs_cancel_request_shape is perennial_workflow_runs_end_request_shape.
-- - A case whose expected result, constraint or input changes in is rewritten, and its name starts with
-- ''. A case of a removed mechanism shows the removal: a retired code refused by its CHECK, or a write of a
-- removed column refused (REFUSE undefined_column).
-- - Part I (ddl_check_v54_parti.sql) is inserted before the summary, and the summary counts it.
-- - Part W keeps the rows that still exist in columns, shows the removal of the two bounded start rows, and adds
-- the rows of, each printed as one DDLWIDTH line.
-- ddl_check_v53.sql: written by from
-- ddl_check_v52.sql and ddl_check_v53_parth.sql. What changes in parts A to G and in part W:
-- - Every helper names every column of its table: a new nullable column as NULL, or as the value a case needs
-- (a quarantined run has its quarantined_at; an origin 2 run has its schedule_name_id). The helper arguments
-- that fed removed columns are gone: p_stopped_by, p_failed_hook, p_hooks and p_pause_expiry of ddl_run_sql,
-- p_stopped_by of ddl_run2_sql, p_hook_run of ddl_step_sql, p_on_error of ddl_run52_sql, and p_probation of
-- ddl_worker_state_sql and ddl_worker_state52_sql.
-- - Every positional insert has its width: the inbox (no ending_hooks), incidents (no event_seq, kind, half),
-- workflow versions (hook_task_name_ids), cluster settings (cluster_cap; one request_record_days for the two
-- windows of ).
-- - ddl_case reports a write that names a removed column or table as REFUSE undefined_column:<name> or
-- REFUSE undefined_table:<name>, and a unique violation on a leaf of a partitioned index with the name of the
-- index of the parent table.
-- - A case whose expected result, constraint or input changes in is rewritten, and its name starts with
-- ''. A case of a removed mechanism shows the removal: a retired code refused by its CHECK, a write of a
-- removed column refused, or a catalog check that a removed CHECK is gone.
-- - Part H (ddl_check_v53_parth.sql) is inserted before the summary, and the summary counts it: the cases of the hook
-- primitive, of the primitives redesign, of, 47 and 49, and of the attack
-- fixes and.
-- - Part W keeps the rows in columns and adds the rows of, each printed as one DDLWIDTH line.
-- ddl_check_v52.sql: written by from
-- ddl_check_v51.sql and ddl_check_v52_partg.sql (part G: the CHECKs of; every insert names
-- the new columns; the cases whose expected result changes are marked ''). ddl_check_v51.sql: written
-- by from
-- ddl_check_v5.sql and ddl_check_v51_partf.sql (part F: the CHECKs of the amendments for the API; the five cases
-- that change are marked ''). ddl_check_v5.sql: written by from
-- in names. Run after the schema in a scratch
-- database. Each case inserts one row in a subtransaction and reports PASS when the result is the expected one
-- (ACCEPT, or REFUSE with the named constraint).
-- names, with the cases whose expected result changes rewritten. Parts A, B and C: the 98
-- cases of. Part D: the CHECKs that adds or changes.
\set ON_ERROR_STOP on
\pset pager off

-- Plain LIST leaves (the RANGE level is not needed for row checks).
CREATE TABLE perennial_workflow_runs_c3 PARTITION OF perennial_workflow_runs FOR VALUES IN (3);
CREATE TABLE perennial_workflow_run_steps_c3 PARTITION OF perennial_workflow_run_steps FOR VALUES IN (3);
CREATE TABLE perennial_task_run_ends_c1 PARTITION OF perennial_task_run_ends FOR VALUES IN (1);
CREATE TABLE perennial_task_run_superseded_attempts_c1 PARTITION OF perennial_task_run_superseded_attempts
    FOR VALUES IN (1);
CREATE TABLE perennial_task_runs_c1 PARTITION OF perennial_task_runs FOR VALUES IN (1)
    WITH (fillfactor = 100, autovacuum_enabled = false);

CREATE TABLE ddl_results (n serial, part text, name text, expected text, got text, detail text, pass boolean);

-- seed rows of the registry foreign keys. The cases of parts A to K write registry rows that later cases
-- name; a reference that no earlier accepted case writes finds its row here: queues 1, 2, 201, 202 (a case that writes
-- queue 201 is refused by a CHECK first), task options 1, workers 2 and 7, workflows 1, 2, 3, 9, versions 1 and 2
-- (version number 100, which no case writes), retention classes 1 (task, 30 days) and 3 (workflow, 30 days) with the
-- leaf width, task name 1, schedule names 2 to 13, 40 and 41. ddl_seed writes them ON CONFLICT DO NOTHING; part
-- W calls it again after a TRUNCATE... CASCADE of a registry table.
CREATE FUNCTION ddl_seed() RETURNS void LANGUAGE sql AS $$
    INSERT INTO perennial_queues VALUES (1, 50, 1, 'ddl.seed.default'), (2, 50, 1, 'ddl.seed.wakeups'),
        (201, 50, 2, 'ddl.seed.capped'), (202, 50, 2, 'ddl.seed.capped2') ON CONFLICT DO NOTHING;
    INSERT INTO perennial_task_options VALUES (1, '00000000-0000-0000-0000-000000000001', '\x00') ON CONFLICT DO NOTHING;
    INSERT INTO perennial_workers VALUES (2, 0, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, NULL, NULL, 1, 'h', 'p', '\x00', 1),
        (7, 0, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, NULL, NULL, 1, 'h', 'p', '\x00', 1) ON CONFLICT DO NOTHING;
    INSERT INTO perennial_workflows VALUES (1, 1, 'ddl.seed.graph'), (2, 2, 'ddl.seed.durable'), (3, 2, 'ddl.seed.limited'),
        (9, 2, 'ddl.seed.v55') ON CONFLICT DO NOTHING;
    INSERT INTO perennial_retention_classes VALUES (1, 1, 1, 30, 2), (3, 2, 1, 30, 2) ON CONFLICT DO NOTHING;
    INSERT INTO perennial_workflow_versions VALUES (1, 1, NULL, NULL, 1, 50, 100, 2, NULL, 2, NULL, NULL, perennial_now(), 3),
        (2, 2, NULL, NULL, 1, 50, 100, 2, NULL, 2, NULL, NULL, perennial_now(), 3) ON CONFLICT DO NOTHING;
    INSERT INTO perennial_task_names VALUES (1, 1, 7, NULL, 1, 1, 2, NULL, 'ddl.seed.task', 1) ON CONFLICT DO NOTHING;
    -- the run limits that a binding of scope 2 and of scope 3 names: a binding carries the scope of its limit
    INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, when_full, name, key_field, scope, initial_max_open)
        VALUES (9301, 5, NULL, 1, 'ddl.seed.limit.field', 'tenant', 2, 1),
               (9302, 5, NULL, 1, 'ddl.seed.limit.creating_run', NULL, 3, 1) ON CONFLICT DO NOTHING;
    INSERT INTO perennial_schedule_names SELECT k, 'ddl.seed.schedule.' || k
        FROM (SELECT generate_series(2, 13) AS k UNION ALL SELECT 40 UNION ALL SELECT 41) s ON CONFLICT DO NOTHING;
$$;
SELECT ddl_seed();

-- the attempt columns of a wake-up case that have a value, as a column list and a value list (each
-- with a leading comma); a wake-up insert names them, so the wake-up table refuses them (it has no such column).
CREATE FUNCTION ddl_wake_extra(p_names text[], p_vals text[]) RETURNS text[] LANGUAGE sql AS $$
    SELECT ARRAY[coalesce(string_agg(', ' || n, '' ORDER BY i), ''), coalesce(string_agg(', ' || v, '' ORDER BY i), '')]
    FROM unnest(p_names, p_vals) WITH ORDINALITY AS u(n, v, i) WHERE v IS NOT NULL AND upper(v) <> 'NULL'
$$;


CREATE FUNCTION ddl_case(p_part text, p_name text, p_expected text, p_sql text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    v_got text := 'ACCEPT';
    v_detail text := '';
BEGIN
    BEGIN
        EXECUTE p_sql;
    EXCEPTION WHEN not_null_violation THEN
        GET STACKED DIAGNOSTICS v_detail = COLUMN_NAME;
        v_detail := 'not_null:' || v_detail;
        v_got := 'REFUSE';
    WHEN check_violation OR unique_violation OR foreign_key_violation THEN
        -- a foreign key between registry tables reports its name
        GET STACKED DIAGNOSTICS v_detail = CONSTRAINT_NAME;
        -- a unique index of a partitioned table reports the index of its leaf; name the index of the parent
        SELECT coalesce((SELECT p.relname FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid
                         JOIN pg_class p ON p.oid = i.inhparent
                         WHERE c.relname = v_detail AND c.relkind = 'i'
                           AND c.relnamespace = current_schema()::regnamespace), v_detail) INTO v_detail;
        v_got := 'REFUSE';
    -- a write that names a removed column or table shows the removal
    WHEN undefined_column THEN
        GET STACKED DIAGNOSTICS v_detail = MESSAGE_TEXT;
        v_detail := 'undefined_column:' || coalesce(substring(v_detail FROM 'column "([^"]+)"'), v_detail);
        v_got := 'REFUSE';
    WHEN undefined_table THEN
        GET STACKED DIAGNOSTICS v_detail = MESSAGE_TEXT;
        v_detail := 'undefined_table:' || coalesce(substring(v_detail FROM 'relation "([^"]+)"'), v_detail);
        v_got := 'REFUSE';
    END;
    INSERT INTO ddl_results (part, name, expected, got, detail, pass)
    VALUES (p_part, p_name, p_expected, v_got, v_detail, split_part(p_expected, ' ', 1) = v_got
            AND (p_expected NOT LIKE 'REFUSE %' OR v_detail = split_part(p_expected, ' ', 2)));
END $$;

-- Every rule of the schema with the name of its constraint and its text: a CHECK of a table, and a rule that lives
-- in the refusing function of a table (0002_row_rules.sql), read from the refusal of that rule in the function. So a
-- case that reads the text of a rule finds it in each form of the schema.
CREATE FUNCTION ddl_check_rules() RETURNS TABLE (conname text, definition text) LANGUAGE sql STABLE AS $$
    SELECT c.conname::text, pg_get_constraintdef(c.oid)
    FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid
    WHERE r.relnamespace = current_schema()::regnamespace AND c.contype = 'c'
    UNION ALL
    SELECT m[2], 'CHECK ((' || m[1] || '))'
    FROM pg_proc p
    CROSS JOIN LATERAL regexp_matches(p.prosrc,
        'IF NOT \((.*?)\) THEN\n\s+RAISE EXCEPTION USING ERRCODE = ''check_violation''[^\n]*\n\s+CONSTRAINT = ''([a-z0-9_]+)''',
        'g') m
    WHERE p.pronamespace = current_schema()::regnamespace AND p.proname ~ '_refuse_row$'
$$;

-- A workflow run with the given state columns; every other column fixed (a durable function, class 3).
-- p_pause, p_quarantine: reason codes or NULL. A quarantined run has its event seq and its feed position
-- . an ended run has its end position; every run has its
-- due time.
CREATE FUNCTION ddl_run_sql(p_state int, p_pause text, p_quarantine text, p_intended text, p_ending_at text,
                            p_policy text, p_outcome text, p_ended_at text) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, ending_cause, run_trace_id, run_span_id)
    SELECT u, u, NULL, u, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), now(), %s, %s, NULL, NULL, %s, %s, %s, %s, NULL, NULL, 1, NULL, NULL, 0, 0, 1, 1, 0, NULL, NULL, NULL, NULL, NULL, %s, %s, %s, %s, 2, 0, 1, 0, 0, %s, NULL, 1, NULL, %s, 3, '\x00', %s, NULL, %s, NULL, 1, %s, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$f$, p_ended_at, p_ending_at, CASE WHEN p_pause <> 'NULL' THEN '1' ELSE 'NULL' END, CASE WHEN p_quarantine <> 'NULL' THEN '1' ELSE 'NULL' END, CASE WHEN p_quarantine <> 'NULL' THEN 'now()' ELSE 'NULL' END, CASE WHEN p_ended_at = 'NULL' THEN 'NULL' ELSE '1' END, p_state, p_pause, p_quarantine, p_intended, CASE WHEN p_quarantine = '4' THEN '2' ELSE '1' END, p_policy, p_outcome, CASE WHEN p_quarantine <> 'NULL' THEN '''\x00''' ELSE 'NULL' END, CASE WHEN p_ending_at = 'NULL' THEN 'NULL' ELSE CASE CASE WHEN p_intended = 'NULL' THEN p_state::text ELSE p_intended END WHEN '9' THEN '10' WHEN '10' THEN '13' ELSE '8' END END)
$$;

------------------------------------------------------------------------------------------------------------------------
-- Part A: the cases in names (state 2 held -> 3 quarantined or 2 paused; state 3 ending -> 4; state 4
-- held while ending -> 5 quarantined while ending or 6 end hook failed; end states 5..8 -> 7..10)
------------------------------------------------------------------------------------------------------------------------
SELECT ddl_case('A', 'run: quarantined while ending with the crash limit', 'ACCEPT',
    ddl_run_sql(5, 'NULL', '4', '9', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('A', 'run: quarantined while ending with record unreadable', 'ACCEPT',
    ddl_run_sql(5, 'NULL', '7', '8', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('A', 'run: quarantined while ending with a pause reason', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run_sql(5, '1', 'NULL', '9', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('A', 'run: ending (failed) keeps the Err', 'ACCEPT',
    ddl_run_sql(4, 'NULL', 'NULL', '8', 'now()', '1', '''\x01''', 'NULL'));
SELECT ddl_case('A', 'run: ending (completed) keeps the return value (no hook choice to skip)', 'ACCEPT',
    ddl_run_sql(4, 'NULL', 'NULL', '7', 'now()', '2', '''\x01''', 'NULL'));
SELECT ddl_case('A', 'run: ending (cancelled) with an outcome', 'REFUSE perennial_workflow_runs_outcome_by_state',
    ddl_run_sql(4, 'NULL', 'NULL', '9', 'now()', '1', '''\x01''', 'NULL'));
SELECT ddl_case('A', 'run: ending (completed) with no hook choice', 'ACCEPT',
    ddl_run_sql(4, 'NULL', 'NULL', '7', 'now()', '2', 'NULL', 'NULL'));
SELECT ddl_case('A', 'run: ending without its ending time and policy', 'REFUSE perennial_workflow_runs_ending_shape',
    ddl_run_sql(4, 'NULL', 'NULL', '8', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('A', 'run: quarantined with an intended end', 'REFUSE perennial_workflow_runs_intended_end_by_state',
    ddl_run_sql(3, 'NULL', '1', '9', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('A', 'run: cancelled after ending keeps its policy', 'ACCEPT',
    ddl_run_sql(9, 'NULL', 'NULL', 'NULL', 'now()', '2', 'NULL', 'now()'));
SELECT ddl_case('A', 'run: completed from active, no ending facts', 'ACCEPT',
    ddl_run_sql(7, 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', '''\x01''', 'now()'));
SELECT ddl_case('A', 'run: state 6 (end hook failed) with its ending facts: an intended end fits states 4 and 5 only', 'REFUSE perennial_workflow_runs_intended_end_by_state',
    ddl_run_sql(11, 'NULL', 'NULL', '8', 'now()', '1', 'NULL', 'NULL'));

-- Steps (a durable run, class 3; graph task steps have the three counters). a wait (kinds 13, 14) names
-- whether the end request is a member: false here.
CREATE FUNCTION ddl_step_sql(p_kind int, p_state int, p_rank text, p_ended_at text, p_started_at text,
                             p_counters boolean, p_bound text, p_task boolean) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_steps (workflow_run_id, span_id, wake_up_span_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids)
    VALUES (uuidv7(), perennial_mint_span_id(), perennial_mint_span_id(), %s, %s, NULL, NULL, NULL, %s, %s, NULL, NULL, NULL, 1, %s, %s, NULL, NULL, %s, %s, %s, %s, %s, 3, NULL, NULL, NULL, NULL)$f$, CASE WHEN p_task THEN 'uuidv7()' ELSE 'NULL' END, CASE WHEN p_kind = 4 THEN 'uuidv7()' ELSE 'NULL' END, p_started_at, p_ended_at, p_rank, p_bound, CASE WHEN p_counters THEN '0' ELSE 'NULL' END, CASE WHEN p_counters THEN '0' ELSE 'NULL' END, CASE WHEN p_counters THEN '0' ELSE 'NULL' END, p_kind, p_state)
$$;
SELECT ddl_case('A', 'step: kind 11 ended with no rank: every ended step has its rank', 'REFUSE perennial_workflow_run_steps_ended_by_state',
    ddl_step_sql(22, 4, 'NULL', 'now()', 'now()', false, 'NULL', true));
SELECT ddl_case('A', 'step: kind 11 (after-end hook) is retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step_sql(22, 4, '3', 'now()', 'now()', false, 'NULL', true));
SELECT ddl_case('A', 'step: queued task ended with no rank', 'REFUSE perennial_workflow_run_steps_ended_by_state',
    ddl_step_sql(1, 4, 'NULL', 'now()', 'now()', false, 'NULL', true));
SELECT ddl_case('A', 'step: child step released (LET_CHILD_FINISH)', 'ACCEPT',
    ddl_step_sql(4, 8, '2', 'now()', 'now()', false, 'NULL', false));
SELECT ddl_case('A', 'step: task step released', 'REFUSE perennial_workflow_run_steps_released_only_children',
    ddl_step_sql(1, 8, '2', 'now()', 'now()', false, 'NULL', true));
SELECT ddl_case('A', 'step: started graph task step without its input bound', 'REFUSE perennial_workflow_run_steps_input_bound_shape',
    ddl_step_sql(1, 3, 'NULL', 'NULL', 'now()', true, 'NULL', true));
SELECT ddl_case('A', 'step: started graph task step with its input bound', 'ACCEPT',
    ddl_step_sql(1, 3, 'NULL', 'NULL', 'now()', true, '5', true));
-- A run limit key on a step: the build stores it on a graph task or child step only (a durable step's run holds
-- its own key; its case follows ddl_step53_sql).
SELECT ddl_case('A', 'step: a pending graph task step with its run limit key', 'ACCEPT',
    replace(replace(ddl_step_sql(1, 1, 'NULL', 'NULL', 'NULL', true, 'NULL', false),
        'hook_target_ids)', 'hook_target_ids, limit_key_digest)'), 'NULL, NULL, NULL, NULL)', 'NULL, NULL, NULL, NULL, uuidv7())'));
SELECT ddl_case('A', 'step: kind 10 (before-end hook) is retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step_sql(23, 3, 'NULL', 'NULL', 'now()', false, 'NULL', true));

-- Inbox
SELECT ddl_case('A', 'inbox: cancel command with its policy', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 3, NULL, 2)$q$);
SELECT ddl_case('A', 'inbox: cancel command without a policy', 'REFUSE perennial_workflow_run_inbox_policy_by_command',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 3, NULL, NULL)$q$);
SELECT ddl_case('A', 'inbox: pause command with a policy', 'REFUSE perennial_workflow_run_inbox_policy_by_command',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 1, NULL, 1)$q$);
SELECT ddl_case('A', 'inbox: step ended with no policy columns', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, 4, 1, 1, NULL, NULL, NULL)$q$);

-- Queue entries. p_origin: the attempt origin (NULL for a wake-up); p_run: whether workflow_run_id is set.
CREATE FUNCTION ddl_entry_sql(p_kind int, p_state int, p_lease text, p_parked text, p_stripe text,
                              p_origin text DEFAULT NULL, p_run boolean DEFAULT false, p_claimed_at text DEFAULT NULL,
                              p_claims text DEFAULT NULL, p_begun_at text DEFAULT NULL) RETURNS text
LANGUAGE sql AS $$
SELECT CASE WHEN p_kind = 1 THEN format($f$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe, step_seq)
    VALUES (uuidv7(), %s, NULL, now(), %s, %s, %s, %s, NULL, %s, NULL, NULL, 1, %s, %s, NULL, 50, %s, %s, %s, %s, %s, NULL, 1, %s, NULL, %s)$f$, CASE WHEN p_run THEN 'uuidv7()' ELSE 'NULL' END, p_lease, coalesce(p_claimed_at, CASE WHEN p_state IN (2, 3) THEN 'now()' ELSE 'NULL' END), p_parked, CASE WHEN p_state IN (2, 3) THEN '7' ELSE 'NULL' END, coalesce(p_begun_at, CASE WHEN p_state = 3 THEN 'now()' ELSE 'NULL' END), CASE WHEN p_state IN (2, 3) THEN '1' ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, p_state, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, coalesce(p_claims, CASE WHEN p_kind = 1 THEN CASE WHEN p_state IN (2, 3) THEN '1' ELSE '0' END
                    ELSE 'NULL' END), coalesce(p_origin, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END, p_stripe, CASE WHEN p_origin = '4' THEN '1' ELSE 'NULL' END)
    ELSE (SELECT format($f$INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, claimed_at, parked_at, claim_generation, limit_wait_seq, deadline, route_id, worker_id, run_limit_id, priority, state, retention_class_id, queue_stripe, cluster_stripe%s)
    VALUES (uuidv7(), NULL, now(), %s, %s, %s, NULL, NULL, 1, %s, NULL, 50, %s, 1, %s, NULL%s)$f$, (z.x)[1], coalesce(p_claimed_at, CASE WHEN p_state IN (2, 3) THEN 'now()' ELSE 'NULL' END), p_parked, CASE WHEN p_state IN (2, 3) THEN '7' ELSE 'NULL' END, CASE WHEN p_state IN (2, 3) THEN '1' ELSE 'NULL' END, p_state, p_stripe, (z.x)[2])
     FROM (SELECT ddl_wake_extra(ARRAY['owner_workflow_run_id', 'lease_until', 'begun_at', 'stop_requested_at', 'task_name_id', 'attempt', 'claims', 'origin', 'suspect_count', 'stop_cause']::text[], ARRAY[format('%s', CASE WHEN p_run THEN 'uuidv7()' ELSE 'NULL' END), format('%s', p_lease), format('%s', coalesce(p_begun_at, CASE WHEN p_state = 3 THEN 'now()' ELSE 'NULL' END)), format('NULL'), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', coalesce(p_claims, CASE WHEN p_kind = 1 THEN CASE WHEN p_state IN (2, 3) THEN '1' ELSE '0' END
                    ELSE 'NULL' END)), format('%s', coalesce(p_origin, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END)), format('%s', CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END), format('NULL')]::text[]) AS x) z) END
$$;
SELECT ddl_case('A', 'entry: claimed attempt with its lease', 'ACCEPT', ddl_entry_sql(1, 2, $x$now() + interval '60 seconds'$x$, 'NULL', '1'));
SELECT ddl_case('A', 'entry: claimed attempt without a lease', 'REFUSE perennial_attempt_queue_lease_by_state',
    ddl_entry_sql(1, 2, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('A', 'entry: claimed wake-up with a lease (wake-ups have no lease)', 'REFUSE undefined_column:lease_until',
    ddl_entry_sql(2, 2, 'now()', 'NULL', 'NULL'));
SELECT ddl_case('A', 'entry: claimed wake-up', 'ACCEPT', ddl_entry_sql(2, 2, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('A', 'entry: parked attempt', 'ACCEPT', ddl_entry_sql(1, 4, 'NULL', 'now()', 'NULL', '4', true));
SELECT ddl_case('A', 'entry: parked attempt without its parked time', 'REFUSE perennial_attempt_queue_parked_by_state',
    ddl_entry_sql(1, 4, 'NULL', 'NULL', 'NULL', '4', true));
SELECT ddl_case('A', 'entry: parked wake-up', 'REFUSE perennial_wake_up_queue_parked_by_state',
    ddl_entry_sql(2, 4, 'NULL', 'now()', 'NULL'));
SELECT ddl_case('A', 'entry: waiting attempt that holds a queue permit', 'REFUSE perennial_attempt_queue_permits_only_when_claimed_or_begun',
    ddl_entry_sql(1, 1, 'NULL', 'NULL', '1'));

-- Idempotency keys
SELECT ddl_case('A', 'key: a workflow key kept with its run (window kind 2): the column window_kind is gone (one window)', 'REFUSE undefined_column:window_kind',
    $q$INSERT INTO perennial_idempotency_keys (window_kind) VALUES (2)$q$);
SELECT ddl_case('A', 'key: a workflow key with a 90-day window (30-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '90 days', 2, 1, NULL)$q$);
SELECT ddl_case('A', 'key: a task key with a 90-day window (30-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '90 days', 1, 1, NULL)$q$);
SELECT ddl_case('A', 'key: a task key kept forever (window kind 2): the column window_kind is gone (one window)', 'REFUSE undefined_column:window_kind',
    $q$INSERT INTO perennial_idempotency_keys (window_kind) VALUES (2)$q$);
SELECT ddl_case('A', 'key: ended windowed key without its expiry', 'REFUSE perennial_idempotency_keys_expiry_by_state',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '1 day', 1, 2, 1)$q$);

-- Times written across two transactions (a backward step of the database clock). Column order of the task run end:
-- task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, worker_id, error_code_id, final_attempt,
-- claims, outcome, ended_by, retention_class_id, error_message, result.
SELECT ddl_case('A', 'end: ended_at before began_at', 'REFUSE perennial_task_run_ends_began_before_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now() + interval '2 seconds', 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('A', 'end: ended_at = greatest(now, began_at) after a backward step', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, greatest(now(), now() + interval '2 seconds'), now(), now() + interval '2 seconds', 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('A', 'worker: dead_at = greatest(now, alive_at) after a backward step', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (1, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now() + interval '2 seconds', greatest(now(), now() + interval '2 seconds'), NULL, NULL, NULL, 1, 'h', 'p', '\x00', 1)$q$);

-- Retention catalog: lower_id, upper_id, closed_at, purged_at, dropped_at, run_rows_lost_at, range_id, retention_class_id, state
SELECT ddl_case('A', 'range: dropped range kept with its facts', 'ACCEPT',
    $q$INSERT INTO perennial_partition_ranges VALUES ('01000000-0000-0000-0000-000000000000', '02000000-0000-0000-0000-000000000000', now(), NULL, now(), NULL, 1, 1, 4)$q$);
SELECT ddl_case('A', 'range: dropped range without its drop time', 'REFUSE perennial_partition_ranges_closed_by_state',
    $q$INSERT INTO perennial_partition_ranges VALUES ('03000000-0000-0000-0000-000000000000', '04000000-0000-0000-0000-000000000000', now(), NULL, NULL, NULL, 2, 1, 4)$q$);

------------------------------------------------------------------------------------------------------------------------
-- Part B: the CHECKs that adds or changes
------------------------------------------------------------------------------------------------------------------------
-- The two stopped states and their properties
SELECT ddl_case('B', 'run: paused by the operator', 'ACCEPT',
    ddl_run_sql(2, '1', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: pause reason 2 (on_error pause) is retired', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run_sql(2, '4', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: paused without a pause reason', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run_sql(2, 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: paused with a quarantine reason', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run_sql(2, '1', '1', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run quarantined while paused at the crash limit', 'ACCEPT',
    ddl_run_sql(6, '1', '4', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run quarantined while paused by JOURNAL_MISMATCH (not an engine stop of a paused run)', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run_sql(6, '1', '2', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run quarantined while paused without its pause reason', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run_sql(6, 'NULL', '4', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: quarantined, UNHANDLED_EXCEPTION', 'ACCEPT',
    ddl_run_sql(3, 'NULL', '1', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: quarantined, GRAPH_BUILDER_NOT_REGISTERED', 'ACCEPT',
    ddl_run_sql(3, 'NULL', '8', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: quarantined with a pause reason', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run_sql(3, '1', '1', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: the pause age expiry is retired: no column pause_expires_at', 'REFUSE undefined_column:pause_expires_at',
    $q$INSERT INTO perennial_workflow_runs (pause_expires_at) VALUES (now())$q$);
SELECT ddl_case('B', 'run: quarantined without a reason', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run_sql(3, 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: quarantined while ending with JOURNAL_MISMATCH', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run_sql(5, 'NULL', '2', '8', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: the failed hook step is retired with state 6: no column failed_hook_step_seq', 'REFUSE undefined_column:failed_hook_step_seq',
    $q$INSERT INTO perennial_workflow_runs (failed_hook_step_seq) VALUES (12)$q$);
SELECT ddl_case('B', 'run: state 6 (end hook failed) is retired', 'REFUSE perennial_workflow_runs_state_known',
    ddl_run_sql(11, 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('B', 'run: the hook choice of an ending is retired: no column ending_hooks', 'REFUSE undefined_column:ending_hooks',
    $q$INSERT INTO perennial_workflow_runs (ending_hooks) VALUES (2)$q$);
SELECT ddl_case('B', 'run: the CHECK failed_hook_by_state is dropped, and the stopped index names no failed hook step (states 2, 3, 5, 11)', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF EXISTS (SELECT 1 FROM ddl_check_rules()
                   WHERE conname IN ('perennial_workflow_runs_failed_hook_by_state'))
           OR pg_get_indexdef('perennial_workflow_runs_stopped'::regclass) LIKE '%failed_hook%' THEN
            RAISE check_violation USING CONSTRAINT = 'failed_hook_still_present';
        END IF;
    END $d$$q$);
SELECT ddl_case('B', 'run: cancel of an ending run with a stored Err keeps failed and widens the policy', 'ACCEPT',
    ddl_run_sql(4, 'NULL', 'NULL', '8', 'now()', '2', '''\x01''', 'NULL'));
SELECT ddl_case('B', 'run: quarantined while ending (failed) keeps the Err', 'ACCEPT',
    ddl_run_sql(5, 'NULL', '4', '8', 'now()', '1', '''\x01''', 'NULL'));
SELECT ddl_case('B', 'run: expired from quarantine (the run deadline applies), ending facts kept', 'ACCEPT',
    ddl_run_sql(10, 'NULL', 'NULL', 'NULL', 'now()', '1', 'NULL', 'now()'));

-- Queue entries: origin, claimed_at, claims
SELECT ddl_case('B', 'entry: step attempt (origin 4) names its workflow run', 'ACCEPT',
    ddl_entry_sql(1, 1, 'NULL', 'NULL', 'NULL', '4', true));
SELECT ddl_case('B', 'entry: step attempt (origin 4) without its workflow run', 'REFUSE perennial_attempt_queue_attempt_shape',
    ddl_entry_sql(1, 1, 'NULL', 'NULL', 'NULL', '4', false));
SELECT ddl_case('B', 'entry: a run hook (origin 6) names its workflow run, for retention', 'ACCEPT',
    ddl_entry_sql(1, 1, 'NULL', 'NULL', 'NULL', '6', true));
SELECT ddl_case('B', 'entry: plain send (origin 1) with a workflow run', 'REFUSE perennial_attempt_queue_attempt_shape',
    ddl_entry_sql(1, 1, 'NULL', 'NULL', 'NULL', '1', true));
SELECT ddl_case('B', 'entry: claimed attempt without its claim time', 'REFUSE perennial_attempt_queue_claimed_at_by_state',
    ddl_entry_sql(1, 2, 'now()', 'NULL', 'NULL', '1', false, 'NULL'));
SELECT ddl_case('B', 'entry: begun attempt that began before its claim', 'REFUSE perennial_attempt_queue_claimed_at_by_state',
    ddl_entry_sql(1, 3, $x$now() + interval '60 seconds'$x$, 'NULL', 'NULL', '1', false, 'now()', '1', $x$now() - interval '1 second'$x$));
SELECT ddl_case('B', 'entry: claimed attempt with zero claims', 'REFUSE perennial_attempt_queue_attempt_shape',
    ddl_entry_sql(1, 2, $x$now() + interval '60 seconds'$x$, 'NULL', 'NULL', '1', false, 'now()', '0'));
SELECT ddl_case('B', 'entry: waiting attempt released after two claims', 'ACCEPT',
    ddl_entry_sql(1, 1, 'NULL', 'NULL', 'NULL', '1', false, 'NULL', '2'));
SELECT ddl_case('B', 'entry: claimed wake-up with its claim time', 'ACCEPT',
    ddl_entry_sql(2, 2, 'NULL', 'NULL', 'NULL', NULL, false, 'now()'));

-- Task run ends and superseded attempts: the claim facts of the final attempt; the code's stop (ended_by 6;
-- the group wait cancel)
SELECT ddl_case('B', 'end: a worker end with its claim time and claims', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, '\x01', NULL)$q$);
SELECT ddl_case('B', 'end: a worker end without its claim time', 'REFUSE perennial_task_run_ends_attempt_group',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, '\x01', NULL)$q$);
SELECT ddl_case('B', 'end: a claim time after the begin', 'REFUSE perennial_task_run_ends_began_before_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now() + interval '2 seconds', now() + interval '1 second', now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, '\x01', NULL)$q$);
SELECT ddl_case('B', 'end: the code''s stop of a begun member (ended_by 6, stop_steps)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 1, NULL, 1, 1, 1, 19, NULL, 3, 6, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('B', 'end: an unknown ended_by code (11)', 'REFUSE perennial_task_run_ends_ended_by_known', $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 1, NULL, 1, NULL, NULL, NULL, NULL, 3, 11, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('B', 'superseded attempt: with its claim facts', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 4, NULL, 1, 1, 19, NULL, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('B', 'superseded attempt: claimed after its begin', 'REFUSE perennial_task_run_superseded_attempts_times',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now() + interval '1 second', now(), now() + interval '2 seconds', now() + interval '3 seconds', 7, 1, 4, NULL, 1, 1, 19, NULL, 1, 1, NULL, NULL)$q$);

-- Task runs: the deadline against the due time (a delayed send)
SELECT ddl_case('B', 'task run: a delayed send with a deadline after its due time', 'ACCEPT',
    $q$INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input, trace_carrier, schedule_name_id, hook_index, key_text, sent_by_workflow_run_id, limit_key_digest, sent_by_step_seq, run_limit_id)
       VALUES (uuidv7(), NULL, uuidv7(), NULL, NULL, NULL, NULL, now(), now() + interval '1 hour', now() + interval '2 hours', CASE WHEN (now() + interval '2 hours') IS NULL THEN NULL ELSE 2 END, 1, 1, 1, NULL, 50, 3, 1, 1, 1, '\x00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('B', 'task run: a deadline before the due time', 'REFUSE perennial_task_runs_deadline_after_due',
    $q$INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input, trace_carrier, schedule_name_id, hook_index, key_text, sent_by_workflow_run_id, limit_key_digest, sent_by_step_seq, run_limit_id)
       VALUES (uuidv7(), NULL, uuidv7(), NULL, NULL, NULL, NULL, now(), now() + interval '2 hours', now() + interval '1 hour', CASE WHEN (now() + interval '1 hour') IS NULL THEN NULL ELSE 2 END, 1, 1, 1, NULL, 50, 3, 1, 1, 1, '\x00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)$q$);

-- Inbox commands, wake-up records
SELECT ddl_case('B', 'inbox: unblock command', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 4, NULL, NULL)$q$);
SELECT ddl_case('B', 'inbox: an unknown command code (13; 11 is retired, 12 is the version move)', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 13, NULL, NULL)$q$);
CREATE TABLE perennial_workflow_run_wake_ups_c3 PARTITION OF perennial_workflow_run_wake_ups FOR VALUES IN (3);
SELECT ddl_case('B', 'wake-up: released by the reaper after a worker loss (not counted)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 10, NULL, 3, perennial_mint_span_id())$q$);

-- Retention classes: one forever class per family
-- class 1 is a seed row; class 2 as in
INSERT INTO perennial_retention_classes VALUES (2, 1, 2, NULL, NULL);
SELECT ddl_case('B', 'class: a second forever class of the task family', 'REFUSE perennial_retention_classes_identity',
    $q$INSERT INTO perennial_retention_classes VALUES (5, 1, 2, NULL, NULL)$q$);
SELECT ddl_case('B', 'class: a second 30-day class of the task family (with the leaf width 2)', 'REFUSE perennial_retention_classes_identity', $q$INSERT INTO perennial_retention_classes VALUES (6, 1, 1, 30, 2)$q$);
SELECT ddl_case('B', 'class: a forever class with a period', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (7, 2, 2, 30, NULL)$q$);

-- Commands that a caller's transaction queued
SELECT ddl_case('B', 'caller command: a queued start', 'ACCEPT',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), NULL, 1, 1, NULL, '\x01', NULL)$q$);
SELECT ddl_case('B', 'caller command: an applied signal with its answer', 'ACCEPT',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), now(), 2, 2, 1, NULL, NULL)$q$);
SELECT ddl_case('B', 'caller command: applied without an answer', 'REFUSE perennial_caller_commands_shape_by_state',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), now(), 3, 2, NULL, NULL, NULL)$q$);
SELECT ddl_case('B', 'caller command: queued that keeps an answer', 'REFUSE perennial_caller_commands_shape_by_state',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), NULL, 4, 1, 2, '\x01', NULL)$q$);

-- Part C: a value that a state needs, given as NULL. A CHECK passes when its expression is NULL; names IS NOT NULL
-- before every value test. ddl_nullholes_v2.sql runs the same inserts on.
SELECT ddl_case('C', 'null: attempt claim route without an execution mode', 'REFUSE not_null:execution_mode',
    $q$INSERT INTO perennial_claim_routes VALUES (9, NULL, 1, 1, NULL)$q$);
SELECT ddl_case('C', 'null: a period class without its period', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (9, 2, 1, NULL, NULL)$q$);
SELECT ddl_case('C', 'null: an attempt entry without its attempt number', 'REFUSE not_null:attempt',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, stop_requested_at, stop_cause, limit_key_digest, limit_wait_seq, run_limit_id) VALUES (uuidv7(), NULL, now(), NULL, NULL, NULL, NULL, NULL, NULL, 1, NULL, 1, 50, 1, NULL, 0, 1, 0, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('C', 'null: an attempt entry without its origin', 'REFUSE not_null:origin',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, queue_stripe, cluster_stripe, stop_requested_at, stop_cause, limit_key_digest, limit_wait_seq, run_limit_id) VALUES (uuidv7(), NULL, now(), NULL, NULL, NULL, NULL, NULL, NULL, 1, NULL, 1, 50, 1, 1, 0, NULL, 0, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('C', 'attempt entry: sent alone, for the test of its task', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, sent_alone) VALUES (uuidv7(), now(), 1, 1, 50, 1, 1, 0, 1, 0, 1, 1)$q$);
SELECT ddl_case('C', 'attempt entry: sent alone, because its task runs alone', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, sent_alone) VALUES (uuidv7(), now(), 1, 1, 50, 1, 1, 0, 1, 0, 1, 2)$q$);
SELECT ddl_case('C', 'attempt entry: sent alone for a cause that no build knows', 'REFUSE perennial_attempt_queue_sent_alone_known',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, sent_alone) VALUES (uuidv7(), now(), 1, 1, 50, 1, 1, 0, 1, 0, 1, 3)$q$);
SELECT ddl_case('C', 'null: an inbox step end without its outcome kind', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, 4, 1, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('C', 'null: a key with keep NULL (Once.forever(key))', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, NULL, 1, 1, NULL)$q$);
-- the ending cause also names an end, so the run with no intended end is refused by the cause shape first
SELECT ddl_case('C', 'null: an ending run without its intended end', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run_sql(4, 'NULL', 'NULL', 'NULL', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('C', 'null: a graph run without its build stage', 'REFUSE perennial_workflow_runs_graph_facts_by_form',
    $q$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id)
    SELECT u, u, NULL, u, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1, 7, NULL, 0, 0, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1, NULL, NULL, NULL, 1, 0, 1, 0, 0, 1, NULL, 1, NULL, NULL, 3, '\x00', NULL, NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$q$);

------------------------------------------------------------------------------------------------------------------------
-- Part D: the CHECKs that adds or changes
------------------------------------------------------------------------------------------------------------------------
-- Queue entries: the B2 lease (claimed and begun attempts), the claim time of wake-ups, the suspect count
SELECT ddl_case('D', 'entry: begun attempt keeps its lease end', 'ACCEPT',
    ddl_entry_sql(1, 3, $x$now() + interval '60 seconds'$x$, 'NULL', 'NULL'));
SELECT ddl_case('D', 'entry: begun attempt without a lease end', 'REFUSE perennial_attempt_queue_lease_by_state',
    ddl_entry_sql(1, 3, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('D', 'entry: a lease end that is not after the claim time', 'REFUSE perennial_attempt_queue_lease_by_state',
    ddl_entry_sql(1, 2, $x$now() - interval '1 second'$x$, 'NULL', 'NULL'));
SELECT ddl_case('D', 'entry: waiting attempt with a lease end', 'REFUSE perennial_attempt_queue_lease_by_state',
    ddl_entry_sql(1, 1, $x$now() + interval '60 seconds'$x$, 'NULL', 'NULL'));
SELECT ddl_case('D', 'entry: claimed wake-up without its claim time', 'REFUSE perennial_wake_up_queue_claimed_at_by_state',
    ddl_entry_sql(2, 2, 'NULL', 'NULL', 'NULL', NULL, false, 'NULL'));
SELECT ddl_case('D', 'entry: waiting wake-up with a claim time', 'REFUSE perennial_wake_up_queue_claimed_at_by_state',
    ddl_entry_sql(2, 1, 'NULL', 'NULL', 'NULL', NULL, false, 'now()'));
CREATE FUNCTION ddl_suspect_sql(p_kind int, p_state int, p_suspects text) RETURNS text LANGUAGE sql AS $$
SELECT CASE WHEN p_kind = 1 THEN format($f$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe)
    VALUES (uuidv7(), NULL, NULL, now(), %s, %s, NULL, %s, NULL, NULL, NULL, NULL, 1, %s, %s, NULL, 50, %s, %s, %s, %s, %s, NULL, 1, NULL, NULL)$f$, CASE WHEN p_kind = 1 AND p_state = 2 THEN $x$now() + interval '60 seconds'$x$ ELSE 'NULL' END, CASE WHEN p_state = 2 THEN 'now()' ELSE 'NULL' END, CASE WHEN p_state = 2 THEN '7' ELSE 'NULL' END, CASE WHEN p_state = 2 THEN '7' ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, p_state, CASE WHEN p_kind = 1 THEN '2' ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN CASE WHEN p_state = 2 THEN '1' ELSE '0' END ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, p_suspects)
    ELSE (SELECT format($f$INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, claimed_at, parked_at, claim_generation, limit_wait_seq, deadline, route_id, worker_id, run_limit_id, priority, state, retention_class_id, queue_stripe, cluster_stripe%s)
    VALUES (uuidv7(), NULL, now(), %s, NULL, %s, NULL, NULL, 1, %s, NULL, 50, %s, 1, NULL, NULL%s)$f$, (z.x)[1], CASE WHEN p_state = 2 THEN 'now()' ELSE 'NULL' END, CASE WHEN p_state = 2 THEN '7' ELSE 'NULL' END, CASE WHEN p_state = 2 THEN '7' ELSE 'NULL' END, p_state, (z.x)[2])
     FROM (SELECT ddl_wake_extra(ARRAY['owner_workflow_run_id', 'lease_until', 'begun_at', 'stop_requested_at', 'task_name_id', 'attempt', 'claims', 'origin', 'suspect_count', 'stop_cause']::text[], ARRAY[format('NULL'), format('%s', CASE WHEN p_kind = 1 AND p_state = 2 THEN $x$now() + interval '60 seconds'$x$ ELSE 'NULL' END), format('NULL'), format('NULL'), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN '2' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN CASE WHEN p_state = 2 THEN '1' ELSE '0' END ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', p_suspects), format('NULL')]::text[]) AS x) z) END
$$;
SELECT ddl_case('D', 'entry: attempt of a solo suspect (suspect count 2)', 'ACCEPT', ddl_suspect_sql(1, 1, '2'));
SELECT ddl_case('D', 'entry: attempt with suspect count 3 (above the bound)', 'REFUSE perennial_attempt_queue_attempt_shape',
    ddl_suspect_sql(1, 1, '3'));
SELECT ddl_case('D', 'null: attempt without its suspect count', 'REFUSE not_null:suspect_count',
    ddl_suspect_sql(1, 1, 'NULL'));
SELECT ddl_case('D', 'entry: wake-up with a suspect count (it lives on the workflow run)', 'REFUSE undefined_column:suspect_count',
    ddl_suspect_sql(2, 1, '0'));
SELECT ddl_case('D', 'entry: probation work (an attempt of a suspect): inserted claimed by its worker, claims 1, suspect count 1', 'ACCEPT',
    ddl_suspect_sql(1, 2, '1'));

-- Workflow runs: the wake-up suspect count; the quarantine event seq (the identity of a compare-and-swap unblock);
-- p_placement: wake_up_placement; p_crash: wake_up_crash_count
CREATE FUNCTION ddl_run2_sql(p_state int, p_pause text, p_quarantine text, p_quarantine_seq text, p_suspects text,
                             p_placement text DEFAULT NULL, p_crash text DEFAULT '0') RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id)
    SELECT u, u, NULL, u, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, NULL, NULL, %s, %s, %s, NULL, NULL, NULL, 1, NULL, NULL, 0, 0, 1, 1, 0, NULL, NULL, NULL, NULL, NULL, %s, %s, %s, NULL, 2, 0, 1, %s, %s, %s, NULL, 1, NULL, NULL, 3, '\x00', NULL, NULL, %s, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$f$, CASE WHEN p_pause <> 'NULL' THEN '1' ELSE 'NULL' END, p_quarantine_seq, CASE WHEN p_quarantine <> 'NULL' THEN 'now()' ELSE 'NULL' END, p_state, p_pause, p_quarantine, p_crash, p_suspects, coalesce(p_placement, CASE WHEN p_suspects NOT IN ('0', '1') OR p_quarantine = '4'
                               OR p_crash <> '0' THEN '2' ELSE '1' END), CASE WHEN p_quarantine <> 'NULL' THEN '''\x00''' ELSE 'NULL' END)
$$;
SELECT ddl_case('D', 'run: wake-up suspect count 2 (the next wake-up runs solo)', 'ACCEPT',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '2'));
SELECT ddl_case('D', 'run: wake-up suspect count 3 (above the bound)', 'REFUSE perennial_workflow_runs_counters',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '3'));
SELECT ddl_case('D', 'run: quarantined with its quarantine event seq', 'ACCEPT',
    ddl_run2_sql(3, 'NULL', '4', '17', '0'));
SELECT ddl_case('D', 'run: quarantined without its quarantine event seq', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run2_sql(3, 'NULL', '1', 'NULL', '0'));
SELECT ddl_case('D', 'run: paused with a quarantine event seq', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run2_sql(2, '1', 'NULL', '17', '0'));

-- Registries: the declared execution mode (no default), wake-up routes with their mode
SELECT ddl_case('D', 'task name with its declared mode (shared thread)', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (101, 1, 1, NULL, 1, 1, 3, NULL, 'd.task.thread', 1)$q$);
SELECT ddl_case('D', 'task name (a queued task) without a declared mode', 'REFUSE perennial_task_names_shape_by_kind',
    $q$INSERT INTO perennial_task_names VALUES (102, 1, 1, NULL, 1, 1, NULL, NULL, 'd.task.none', 1)$q$);
SELECT ddl_case('D', 'task name with an unknown mode', 'REFUSE perennial_task_names_mode_known',
    $q$INSERT INTO perennial_task_names VALUES (103, 1, 1, NULL, 1, 1, 4, NULL, 'd.task.bad', 1)$q$);
SELECT ddl_case('D', 'workflow version with its declared mode (isolated)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (101, 1, NULL, NULL, 1, 50, 9, 1, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'workflow version without a declared mode', 'REFUSE not_null:execution_mode',
    $q$INSERT INTO perennial_workflow_versions VALUES (102, 1, NULL, NULL, 1, 50, 10, NULL, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'workflow version with an unknown mode', 'REFUSE perennial_workflow_versions_mode_known',
    $q$INSERT INTO perennial_workflow_versions VALUES (103, 1, NULL, NULL, 1, 50, 11, 0, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
-- the run deadline of the definition: a positive length exactly with kind 1 (after a length), none with kind 2
SELECT ddl_case('D', 'workflow version with a run deadline after a length', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (104, 1, interval '1 hour', NULL, 1, 50, 12, 1, NULL, 1, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'workflow version with run deadline kind 1 and no length', 'REFUSE perennial_workflow_versions_run_deadline_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (105, 1, NULL, NULL, 1, 50, 13, 1, NULL, 1, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'workflow version with no run deadline and a length', 'REFUSE perennial_workflow_versions_run_deadline_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (106, 1, interval '1 hour', NULL, 1, 50, 14, 1, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'workflow version with a zero run deadline length', 'REFUSE perennial_workflow_versions_run_deadline_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (107, 1, interval '0', NULL, 1, 50, 15, 1, NULL, 1, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'workflow version with an unknown run deadline kind', 'REFUSE perennial_workflow_versions_run_deadline_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (108, 1, NULL, NULL, 1, 50, 16, 1, NULL, 3, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'workflow version without a run deadline kind', 'REFUSE not_null:run_deadline_kind',
    $q$INSERT INTO perennial_workflow_versions VALUES (109, 1, NULL, NULL, 1, 50, 17, 1, NULL, NULL, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('D', 'wake-up route: declared shared async route of a version', 'ACCEPT',
    $q$INSERT INTO perennial_claim_routes VALUES (101, 101, 1, 2, 2)$q$);
SELECT ddl_case('D', 'wake-up route: the ISOLATED route of the same version', 'ACCEPT',
    $q$INSERT INTO perennial_claim_routes VALUES (102, 101, 1, 2, 1)$q$);
SELECT ddl_case('D', 'wake-up route: a second route of the version with the same mode', 'REFUSE perennial_claim_routes_wake_up_identity',
    $q$INSERT INTO perennial_claim_routes VALUES (103, 101, 1, 2, 2)$q$);
SELECT ddl_case('D', 'wake-up route without a workflow version', 'REFUSE perennial_claim_routes_shape_by_kind',
    $q$INSERT INTO perennial_claim_routes VALUES (104, NULL, 1, 2, 2)$q$);

-- Wake-up records: ended_how 1-18, 21, 24-26 and 28-30
SELECT ddl_case('D', 'wake-up: lost with its shared child (11, not counted)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 11, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('D', 'wake-up: end not recorded, reported as a defect (15)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 15, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('D', 'wake-up: lost in a reused child that held only it (16, not counted; fresh-child guard)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 16, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('D', 'wake-up: an unknown ended_how', 'REFUSE perennial_workflow_run_wake_ups_how_known',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 19, NULL, 3, perennial_mint_span_id())$q$);

-- Child incidents: incident_id, xact_id, at, worker_id, exit_value,
-- execution_mode, exit_kind, suspect_count, suspects
SELECT ddl_case('D', 'incident: one row per incident (signal 9, 40 suspects)', 'ACCEPT',
    $q$INSERT INTO perennial_child_process_incidents VALUES (11, now(), 1, 9, 2, 1, 40, '\x01')$q$);
SELECT ddl_case('D', 'incident: a second event of one incident (a half that died again) is refused: one row per incident', 'REFUSE perennial_child_process_incidents_pkey',
    $q$INSERT INTO perennial_child_process_incidents VALUES (11, now(), 1, 80, 2, 2, 20, '\x01')$q$);
SELECT ddl_case('D', 'incident: the event kind (opened, half died again, both halves died) is retired: no column kind', 'REFUSE undefined_column:kind',
    $q$INSERT INTO perennial_child_process_incidents (kind) VALUES (3)$q$);
SELECT ddl_case('D', 'incident: the event number is retired: no column event_seq', 'REFUSE undefined_column:event_seq',
    $q$INSERT INTO perennial_child_process_incidents (event_seq) VALUES (4)$q$);
SELECT ddl_case('D', 'incident: one suspect (a lone run is a certain culprit; one bound for every incident)', 'REFUSE perennial_child_process_incidents_suspect_bounds',
    $q$INSERT INTO perennial_child_process_incidents VALUES (12, now(), 1, 9, 2, 1, 1, '\x01')$q$);
SELECT ddl_case('D', 'incident: 1,001 suspects (above the seat count of one shared child)', 'REFUSE perennial_child_process_incidents_suspect_bounds',
    $q$INSERT INTO perennial_child_process_incidents VALUES (13, now(), 1, 9, 2, 1, 1001, '\x01')$q$);
SELECT ddl_case('D', 'incident: 501 suspects (the half bound of 500 is retired with the halves)', 'ACCEPT',
    $q$INSERT INTO perennial_child_process_incidents VALUES (14, now(), 1, 9, 2, 1, 501, '\x01')$q$);
SELECT ddl_case('D', 'incident: the half number is retired: no column half', 'REFUSE undefined_column:half',
    $q$INSERT INTO perennial_child_process_incidents (half) VALUES (1)$q$);
SELECT ddl_case('D', 'incident: the CHECKs kind_known, seq_by_kind and half_by_kind are dropped with their columns', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF EXISTS (SELECT 1 FROM ddl_check_rules()
                   WHERE conname IN ('perennial_child_process_incidents_kind_known', 'perennial_child_process_incidents_seq_by_kind', 'perennial_child_process_incidents_half_by_kind')) THEN
            RAISE check_violation USING CONSTRAINT = 'incident_event_checks_still_present';
        END IF;
    END $d$$q$);
SELECT ddl_case('D', 'incident: every incident is one event', 'ACCEPT',
    $q$INSERT INTO perennial_child_process_incidents VALUES (17, now(), 1, 9, 2, 1, 20, '\x01')$q$);
SELECT ddl_case('D', 'incident: a signal exit without the signal number', 'REFUSE perennial_child_process_incidents_exit_shape',
    $q$INSERT INTO perennial_child_process_incidents VALUES (18, now(), 1, NULL, 2, 1, 20, '\x01')$q$);
SELECT ddl_case('D', 'incident: a protocol violation with an exit value', 'REFUSE perennial_child_process_incidents_exit_shape',
    $q$INSERT INTO perennial_child_process_incidents VALUES (19, now(), 1, 3, 2, 4, 20, '\x01')$q$);
SELECT ddl_case('D', 'incident: an isolated child (its death is a certain culprit, never an incident)', 'REFUSE perennial_child_process_incidents_mode_shared',
    $q$INSERT INTO perennial_child_process_incidents VALUES (20, now(), 1, 9, 1, 1, 20, '\x01')$q$);
SELECT ddl_case('D', 'incident: an empty suspect list', 'REFUSE perennial_child_process_incidents_suspects_length',
    $q$INSERT INTO perennial_child_process_incidents VALUES (21, now(), 1, 9, 2, 1, 20, '\x')$q$);
DELETE FROM perennial_child_process_incidents;

------------------------------------------------------------------------------------------------------------------------
-- Part E: the CHECKs that adds or changes
------------------------------------------------------------------------------------------------------------------------
-- Workers: reaped_at (a reaper found no entry of the dead worker). Columns: worker_id, beat_count, booted_at, alive_at,
-- dead_at, reaped_at, pid, hostname, process_name, capabilities.
SELECT ddl_case('E', 'worker: dead and reaped (reaped_at after dead_at)', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (301, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), now(), now() + interval '1 second', NULL, NULL, 1, 'h', 'p', '\x00', 1)$q$);
SELECT ddl_case('E', 'worker: reaped while alive (no dead_at)', 'REFUSE perennial_workers_reaped_after_dead',
    $q$INSERT INTO perennial_workers VALUES (302, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, now(), NULL, NULL, 1, 'h', 'p', '\x00', 1)$q$);
SELECT ddl_case('E', 'worker: reaped before its death', 'REFUSE perennial_workers_reaped_after_dead',
    $q$INSERT INTO perennial_workers VALUES (303, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), now(), now() - interval '1 second', NULL, NULL, 1, 'h', 'p', '\x00', 1)$q$);
SELECT ddl_case('E', 'worker: dead, not yet reaped', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (304, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), now(), NULL, NULL, NULL, 1, 'h', 'p', '\x00', 1)$q$);

-- Workflow runs: the placement rule. ddl_run2_sql(state, pause, quarantine, quarantine seq, suspect count, placement,
-- crash count)
SELECT ddl_case('E', 'run: suspect count 2 on the ISOLATED route (placement 2)', 'ACCEPT',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '2', '2', '0'));
SELECT ddl_case('E', 'run: suspect count 2 on the declared route (placement 1)', 'REFUSE perennial_workflow_runs_placement',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '2', '1', '0'));
SELECT ddl_case('E', 'run: a counted wake-up end that blames nobody (28, 29, 30) on the declared route (placement 1)', 'ACCEPT',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '0', '1', '1'));
SELECT ddl_case('E', 'run: quarantined at the crash limit on the declared route', 'REFUSE perennial_workflow_runs_placement',
    ddl_run2_sql(3, 'NULL', '4', '17', '0', '1', '0'));
SELECT ddl_case('E', 'run: quarantined while paused at the crash limit, on the declared route', 'REFUSE perennial_workflow_runs_placement',
    ddl_run2_sql(6, '1', '4', '17', '0', '1', '0'));
SELECT ddl_case('E', 'run: placement 2 kept after a clean wake-up alone (counts 0)', 'ACCEPT',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '0', '2', '0'));
SELECT ddl_case('E', 'run: quarantined for another reason with placement 1', 'ACCEPT',
    ddl_run2_sql(3, 'NULL', '2', '18', '1', '1', '0'));
SELECT ddl_case('E', 'run: an unknown placement (3)', 'REFUSE perennial_workflow_runs_placement',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '0', '3', '0'));
SELECT ddl_case('E', 'null: a run without its placement', 'REFUSE not_null:wake_up_placement',
    ddl_run2_sql(1, 'NULL', 'NULL', 'NULL', '0', 'NULL', '0'));

-- Workflow runs: one stop code (2 include running) for every end with no caller-given policy; cancel and fail carry
-- the operator's policy (1 or 2)
SELECT ddl_case('E', 'run: ending (expired) with include running (2), the policy of an end with no caller-given policy', 'ACCEPT',
    ddl_run_sql(4, 'NULL', 'NULL', '10', 'now()', '2', 'NULL', 'NULL'));
SELECT ddl_case('E', 'run: ending with a third task policy (3; keeps one stop code)', 'REFUSE perennial_workflow_runs_ending_shape',
    ddl_run_sql(4, 'NULL', 'NULL', '10', 'now()', '3', 'NULL', 'NULL'));
SELECT ddl_case('E', 'inbox: a fail command with the operator''s policy', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 5, NULL, 2)$q$);
SELECT ddl_case('E', 'inbox: a fail command without a policy', 'REFUSE perennial_workflow_run_inbox_policy_by_command',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 5, NULL, NULL)$q$);
SELECT ddl_case('E', 'inbox: a pause command with a policy', 'REFUSE perennial_workflow_run_inbox_policy_by_command',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 1, NULL, 2)$q$);

-- Workflow runs: the state quarantined while paused
SELECT ddl_case('E', 'run: quarantined while paused (an operator pause) by an unreadable record (reason 7), placement 1 (pause reason 2 is retired)', 'ACCEPT',
    ddl_run_sql(6, '1', '7', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('E', 'run: quarantined while paused by the parent (pause reason 3, reason 9) keeps its reason and pause event; no pause age expiry (retired)', 'ACCEPT',
    ddl_run_sql(6, '3', '9', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('E', 'run: quarantined while paused without its quarantine reason', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run_sql(6, 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('E', 'run: an unknown state (12)', 'REFUSE perennial_workflow_runs_state_known',
    ddl_run_sql(12, 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('E', 'run: quarantined while paused with an end time', 'REFUSE perennial_workflow_runs_end_time_by_state',
    ddl_run_sql(6, '1', '4', 'NULL', 'NULL', 'NULL', 'NULL', 'now()'));

-- Attempt rows: the seat end code ended_how (one list with the wake-up record). Task run end columns: task_run_id,
-- xact_id, ended_at, claimed_at, began_at, claim_generation, worker_id, error_code_id, final_attempt, claims,
-- ended_how, outcome, ended_by, retention_class_id, error_message, result
-- Neighbour codes: 12 a neighbour of a blocked event loop (NEIGHBOUR_BLOCKED_LOOP), 21 a neighbour
-- killed at the drain bound or in another named-cause kill (NEIGHBOUR_KILLED); never WORKER_CRASHED
SELECT ddl_case('E', 'end: an attempt killed as a neighbour of a blocked event loop (12, NEIGHBOUR_BLOCKED_LOOP)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, 9, 1, 1, 1, 12, 1, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: an attempt killed as a neighbour at the drain bound (21, NEIGHBOUR_KILLED)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, 9, 1, 1, 1, 21, 1, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: a wake-up code (28)', 'REFUSE perennial_task_run_ends_ended_how_known',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, NULL, 1, 1, 1, 28, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: a stop request ended the task run while its attempt ran (20, cancelled)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 1, NULL, 1, 1, 1, 20, NULL, 3, 4, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: a wake-up code on an attempt (5)', 'REFUSE perennial_task_run_ends_ended_how_known',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, NULL, 1, 1, 1, 5, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: an attempt without its seat end code', 'REFUSE perennial_task_run_ends_attempt_group',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, NULL, 1, 1, 1, NULL, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: no attempt (expired) with a seat end code', 'REFUSE perennial_task_run_ends_attempt_group',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 3, NULL, 1, NULL, NULL, 19, NULL, 4, 5, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'superseded attempt: lost with its shared child process (11)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 2, 9, 1, 1, 11, 1, 2, 1, NULL, NULL)$q$);
SELECT ddl_case('E', 'superseded attempt: a stop request (20 ends the task run, so it is never superseded)', 'REFUSE perennial_task_run_superseded_attempts_ended_how_known',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 2, NULL, 1, 1, 20, NULL, 2, 1, NULL, NULL)$q$);
SELECT ddl_case('E', 'superseded attempt: killed as a neighbour at the drain bound (21), retried because auto_retry_for names its code', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 2, 9, 1, 1, 21, 1, 1, 1, NULL, NULL)$q$);

-- Wake-up records: 17 (time limit on a shared seat), 18 (time limit inside a Perennial database call), 21 (a neighbour
-- killed at the drain bound), 26 (a Perennial database call failed for a cause that can clear)
SELECT ddl_case('E', 'wake-up: time limit on a shared seat (17, not counted)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 17, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: time limit inside a Perennial database call (18, not counted)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 18, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: a Perennial database call failed (26, not counted)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 26, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: killed as a neighbour at the drain bound (21, never blamed)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 21, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: an attempt code (20, a stop request) on a wake-up record', 'REFUSE perennial_workflow_run_wake_ups_how_known',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 20, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: an inline step code (22) on a wake-up record', 'REFUSE perennial_workflow_run_wake_ups_how_known',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 22, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: an inline step code (27) on a wake-up record', 'REFUSE perennial_workflow_run_wake_ups_how_known',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 27, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: a refused statement (28)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 28, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: an unreadable record (29)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 29, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: seat end code 31 (the living worker does not hold the wake-up)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 31, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('E', 'wake-up: an unknown seat end code (33)', 'REFUSE perennial_workflow_run_wake_ups_how_known',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 33, NULL, 3, perennial_mint_span_id())$q$);

-- Inline and database steps record their attempts like a queued attempt: the attempt
-- group holds the facts of the wake-up that ran the attempt; seat end code 22 (an inline step stopped by its wake-up's
-- time limit before its own timeout ended it: STOPPED_BY_WAKE_UP_TIME_LIMIT, a placeholder name); a lost inline attempt
-- recorded by the next wake-up has ended_by 2.
SELECT ddl_case('E', 'end: an inline attempt stopped by its wake-up''s time limit (22), recorded by the next wake-up (ended_by 2)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, NULL, 1, 1, 1, 22, NULL, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: an inline attempt whose end a failed database call of its wake-up left unwritten (27), recorded by the next wake-up (ended_by 2)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, NULL, 1, 1, 1, 27, NULL, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: a lost inline attempt with the code of its wake-up record (11), recorded by the next wake-up', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, 9, 1, 2, 1, 11, 1, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'end: a recovered inline attempt without its claim time', 'REFUSE perennial_task_run_ends_attempt_group',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, now(), 7, 1, 2, NULL, 1, 1, 1, 22, NULL, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'superseded attempt: an inline attempt stopped by its wake-up''s time limit (22), retried because auto_retry_for names its code', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 2, NULL, 1, 1, 22, NULL, 2, 1, NULL, NULL)$q$);
SELECT ddl_case('E', 'superseded attempt: an inline attempt whose end a failed database call left unwritten (27), retried because auto_retry_for names its code', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 2, NULL, 1, 1, 27, NULL, 2, 1, NULL, NULL)$q$);
SELECT ddl_case('E', 'superseded attempt: a wake-up code (28)', 'REFUSE perennial_task_run_superseded_attempts_ended_how_known',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 2, NULL, 1, 1, 28, NULL, 1, 1, NULL, NULL)$q$);

-- Steps: the live facts of an inline attempt (inline_attempt_claimed_at, inline_attempt_began_at,
-- inline_attempt_claim_generation): all three or none, only on an inline step (kind 2) in state 3, the claim first.
-- ddl_inline_step_sql(kind, state, ended_at, claimed_at, began_at, generation)
CREATE FUNCTION ddl_inline_step_sql(p_kind int, p_state int, p_ended_at text, p_claimed_at text, p_began_at text,
                                    p_generation text) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_steps (workflow_run_id, span_id, wake_up_span_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids)
    VALUES (uuidv7(), perennial_mint_span_id(), perennial_mint_span_id(), uuidv7(), NULL, uuidv7(), NULL, NULL, now(), %s, %s, %s, %s, 1, %s, NULL, 1, NULL, NULL, NULL, NULL, %s, %s, 3, NULL, NULL, NULL, NULL)$f$, p_ended_at, p_claimed_at, p_began_at, p_generation, CASE WHEN p_state >= 4 THEN '1' ELSE 'NULL' END, p_kind, p_state)
$$;
SELECT ddl_case('E', 'step: inline, started, an attempt in flight with its live facts', 'ACCEPT',
    ddl_inline_step_sql(2, 3, 'NULL', 'now()', 'now()', '9'));
SELECT ddl_case('E', 'step: inline, started, no attempt in flight (a retry wait)', 'ACCEPT',
    ddl_inline_step_sql(2, 3, 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('E', 'step: a queued step (kind 1) with live inline attempt facts', 'REFUSE perennial_workflow_run_steps_inline_attempt_shape',
    ddl_inline_step_sql(1, 3, 'NULL', 'now()', 'now()', '9'));
SELECT ddl_case('E', 'step: an inline step that ended (succeeded) with live attempt facts', 'REFUSE perennial_workflow_run_steps_inline_attempt_shape',
    ddl_inline_step_sql(2, 4, 'now()', 'now()', 'now()', '9'));
SELECT ddl_case('E', 'step: an inline attempt with its generation and no claim time', 'REFUSE perennial_workflow_run_steps_inline_attempt_shape',
    ddl_inline_step_sql(2, 3, 'NULL', 'NULL', 'now()', '9'));
SELECT ddl_case('E', 'step: an inline attempt begun before its claim', 'REFUSE perennial_workflow_run_steps_inline_attempt_shape',
    ddl_inline_step_sql(2, 3, 'NULL', 'now()', $x$now() - interval '1 second'$x$, '9'));

-- Kept table perennial_worker_states (today's DDL, the integer worker id, child_processes; no probation
-- column)
SELECT ddl_case('E', 'worker snapshot: integer worker id, no draining child process (a versioned shape; no probation column) (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    $q$INSERT INTO perennial_worker_states (worker_id, snapshot_at, hostname, pid, processes, max_claim_batch,
       max_claim_per_worker, cluster_wide_cap, queues, queue_priorities, queue_max_concurrency, recovery_config,
       tasks_running, tasks_claimed, memory_usage_mb, memory_percent, cpu_percent, children_memory_mb, worker_started_at,
       slots_down, class_capacity, telemetry, profile_name, child_processes, tasks_without_body)
       VALUES (301, '2026-12-05 00:00:00+00', 'h', 1, 4, 10, 100, NULL, '{default}', '{}', '{}', '{}', 0, 0, NULL, NULL,
       NULL, NULL, '2026-12-05 00:00:00+00', '[]', '{}', '{}', 'default',
       '{"v": 1, "child_processes": [], "total": 0}', '{"v": 1, "first": [], "total": 0}')$q$);
SELECT ddl_case('E', 'worker snapshot: a second snapshot of the same worker at the same time (versioned shapes) (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    $q$INSERT INTO perennial_worker_states (worker_id, snapshot_at, hostname, pid, processes, max_claim_batch,
       max_claim_per_worker, cluster_wide_cap, queues, queue_priorities, queue_max_concurrency, recovery_config,
       tasks_running, tasks_claimed, memory_usage_mb, memory_percent, cpu_percent, children_memory_mb, worker_started_at,
       slots_down, class_capacity, telemetry, profile_name, child_processes, tasks_without_body)
       VALUES (301, '2026-12-05 00:00:00+00', 'h', 1, 4, 10, 100, NULL, '{default}', '{}', '{}', '{}', 0, 0, NULL, NULL,
       NULL, NULL, '2026-12-05 00:00:00+00', '[]', '{}', '{}', 'default',
       '{"v": 1, "child_processes": [], "total": 0}', '{"v": 1, "first": [], "total": 0}')$q$);
SELECT ddl_case('E', 'worker snapshot: the probation column is retired', 'REFUSE undefined_column:probation',
    $q$INSERT INTO perennial_worker_states (probation) VALUES ('{"v": 1}')$q$);

-- Task runs: invocation
SELECT ddl_case('E', 'task run: a plain task run invoked inline', 'REFUSE perennial_task_runs_invocation_by_origin',
    $q$INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input, trace_carrier, schedule_name_id, hook_index, key_text, sent_by_workflow_run_id, limit_key_digest, sent_by_step_seq, run_limit_id)
       VALUES (uuidv7(), NULL, uuidv7(), NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, 1, NULL, 1, NULL, 50, 3, 1, 1, 2, '\x00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('E', 'task run: a step task run with an unknown invocation (4)', 'REFUSE perennial_task_runs_invocation_known',
    $q$INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input, trace_carrier, schedule_name_id, hook_index, key_text, sent_by_workflow_run_id, limit_key_digest, sent_by_step_seq, run_limit_id)
       VALUES (uuidv7(), uuidv7(), NULL, NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, 1, NULL, 1, 3, 50, 3, 1, 4, 4, '\x00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)$q$);

-- Queue permits
SELECT ddl_case('E', 'queue: an unknown permit cap kind', 'REFUSE perennial_queues_permit_cap_kind_known',
    $q$INSERT INTO perennial_queues VALUES (201, 50, 3, 'e.queue.bad')$q$);
SELECT ddl_case('E', 'queue: a name of 255 bytes', 'ACCEPT',
    format($q$INSERT INTO perennial_queues VALUES (9101, 50, 1, %L)$q$, repeat('q', 255)));
SELECT ddl_case('E', 'queue: a name of 255 two-byte characters (510 bytes)', 'REFUSE perennial_queues_name_length',
    format($q$INSERT INTO perennial_queues VALUES (9102, 50, 1, %L)$q$, repeat('é', 255)));
SELECT ddl_case('E', 'queue: a name of 256 bytes', 'REFUSE perennial_queues_name_length',
    format($q$INSERT INTO perennial_queues VALUES (9103, 50, 1, %L)$q$, repeat('q', 256)));
SELECT ddl_case('E', 'queue: an empty name', 'REFUSE perennial_queues_name_length',
    $q$INSERT INTO perennial_queues VALUES (9104, 50, 1, '')$q$);
SELECT ddl_case('E', 'queue permit pool: a capped queue with 100 permits in 4 stripes', 'ACCEPT',
    $q$INSERT INTO perennial_queue_permit_pools VALUES (201, 100, 201, 1, 4)$q$);
SELECT ddl_case('E', 'queue permit pool: zero permits', 'REFUSE perennial_queue_permit_pools_limit_positive',
    $q$INSERT INTO perennial_queue_permit_pools VALUES (202, 0, 202, 1, 1)$q$);
SELECT ddl_case('E', 'queue permit stripe: a second return of one permit (free above capacity)', 'REFUSE perennial_queue_permit_stripes_free_range',
    $q$INSERT INTO perennial_queue_permit_stripes VALUES (201, 1, 25, 26)$q$);

-- Part F: the CHECKs of the amendments for the API, and the CHECKs
-- that the attack on adds. Inserted by
-- before the summary. Each case names its amendment or finding (F1 to F3).

-- an attempt entry with every column named, the two columns included. p_state 3 or 5 (begun facts set);
-- p_cause and p_stop_at are SQL texts; p_origin 1 (plain), 4 (a step), 5 or 6; origins 4 to 6
-- name their workflow run.
CREATE FUNCTION ddl_stop_entry_sql(p_kind int, p_state int, p_cause text, p_stop_at text, p_origin int,
                                   p_begun_at text DEFAULT 'now()', p_worker text DEFAULT '7',
                                   p_lease text DEFAULT $x$now() + interval '60 seconds'$x$,
                                   p_stripe text DEFAULT 'NULL') RETURNS text
LANGUAGE sql AS $$
SELECT CASE WHEN p_kind = 1 THEN format($f$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe, limit_key_digest, limit_wait_seq, run_limit_id, step_seq)
    VALUES (uuidv7(), %s, now() - interval '1 minute', %s, now() - interval '1 second', NULL, 7, %s, %s, NULL, 1, %s, %s, 50, %s, %s, %s, %s, %s, %s, 1, %s, NULL, NULL, NULL, NULL, %s)$f$, CASE WHEN p_kind = 1 AND p_origin IN (4, 5, 6) THEN 'uuidv7()' ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN p_lease ELSE 'NULL' END, p_begun_at, p_stop_at, p_worker, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, p_state, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN p_origin::text ELSE 'NULL' END, CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END, p_cause, p_stripe, CASE WHEN p_origin = 4 THEN '1' ELSE 'NULL' END)
    ELSE (SELECT format($f$INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe, limit_key_digest, limit_wait_seq, run_limit_id%s)
    VALUES (uuidv7(), now() - interval '1 minute', now() - interval '1 second', NULL, 7, NULL, 1, %s, 50, %s, 1, %s, NULL, NULL, NULL, NULL%s)$f$, (z.x)[1], p_worker, p_state, p_stripe, (z.x)[2])
     FROM (SELECT ddl_wake_extra(ARRAY['owner_workflow_run_id', 'lease_until', 'begun_at', 'stop_requested_at', 'task_name_id', 'attempt', 'claims', 'origin', 'suspect_count', 'stop_cause']::text[], ARRAY[format('%s', CASE WHEN p_kind = 1 AND p_origin IN (4, 5, 6) THEN 'uuidv7()' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN p_lease ELSE 'NULL' END), format('%s', p_begun_at), format('%s', p_stop_at), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN p_origin::text ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END), format('%s', p_cause)]::text[]) AS x) z) END
$$;
SELECT ddl_case('F', 'entry: stop requested plain attempt (cause 3 task run cancel, its time after the begin)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 1));
SELECT ddl_case('F', 'entry: stop requested step attempt, cause 4 (workflow run ending)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '4', 'now()', 4));
SELECT ddl_case('F', 'entry: stop requested step attempt, cause 6 (stopped by its workflow''s code, stop_steps)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '6', 'now()', 4));
SELECT ddl_case('F', 'entry: stop requested attempt that holds its queue permit', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 1, 'now()', '7', $x$now() + interval '60 seconds'$x$, '1'));
SELECT ddl_case('F', 'entry: state 5 without its stop cause', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, 'NULL', 'now()', 1));
SELECT ddl_case('F', '/F1 entry: state 5 without its stop request time', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '3', 'NULL', 1));
SELECT ddl_case('F', 'entry: a begun attempt (state 3) with a stop cause', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 3, '3', 'NULL', 1));
SELECT ddl_case('F', 'entry: a begun attempt (state 3) with a stop request time', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 3, 'NULL', 'now()', 1));
SELECT ddl_case('F', 'entry: stop cause 5 (deadline expiry is not a stopper)', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '5', 'now()', 1));
SELECT ddl_case('F', '/F2 entry: cause 3 (task run cancel) on a step attempt', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 4));
SELECT ddl_case('F', '/F2 entry: cause 4 (workflow run ending) on a plain attempt', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '4', 'now()', 1));
SELECT ddl_case('F', '/F2 entry: cause 6 (the code''s stop) on a step hook attempt (origin 5)', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '6', 'now()', 5));
SELECT ddl_case('F', '/F1 entry: the stop request time before the begin', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '3', $x$now() - interval '1 hour'$x$, 1));
SELECT ddl_case('F', 'entry: state 5 without its begin time', 'REFUSE perennial_attempt_queue_begun_at_by_state',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 1, 'NULL'));
SELECT ddl_case('F', 'entry: state 5 without its worker', 'REFUSE perennial_attempt_queue_worker_by_state',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 1, 'now()', 'NULL'));
SELECT ddl_case('F', 'entry: state 5 without its claim lease end', 'REFUSE perennial_attempt_queue_lease_by_state',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 1, 'now()', '7', 'NULL'));
SELECT ddl_case('F', 'entry: a stop requested wake-up (attempts only)', 'REFUSE undefined_column:begun_at',
    ddl_stop_entry_sql(2, 5, '4', 'now()', 1));
SELECT ddl_case('F', 'entry: state 6 is a state (waits for a limit place): a waiting-shaped row with no limit facts, arrival number or parked time', 'REFUSE perennial_attempt_queue_limit_pair',
    ddl_entry_sql(1, 6, 'NULL', 'NULL', 'NULL', NULL, false, NULL, '1'));

-- error data on failed ends and superseded attempts only
SELECT ddl_case('F', 'end: failed with error data', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 1, 1, 1, 19, NULL, 2, 1, 1, 1, 'failed', NULL, '\x0102'::bytea)$q$);
SELECT ddl_case('F', 'end: completed with error data', 'REFUSE perennial_task_run_ends_error_data_by_outcome',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, '\x01'::bytea, '\x0102'::bytea)$q$);
SELECT ddl_case('F', 'end: cancelled with error data (a stop drops it)', 'REFUSE perennial_task_run_ends_error_data_by_outcome',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 1, NULL, 1, NULL, NULL, NULL, NULL, 3, 3, 1, 1, NULL, NULL, '\x0102'::bytea)$q$);
SELECT ddl_case('F', 'superseded attempt: with error data', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 4, NULL, 1, 1, 19, NULL, 1, 1, 'failed', '\x0102'::bytea)$q$);

-- F3: a stopper's end is cancelled; seat end code 20 only on a stopper's end
SELECT ddl_case('F', '/F3 end: a stop-requested attempt ended cancelled by its worker (ended_by 3, seat end 19)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 1, NULL, 1, 1, 1, 19, NULL, 3, 3, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('F', '/F3 end: a stop-requested attempt ended cancelled by the reaper (ended_by 4, seat end 10)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 1, NULL, 1, 1, 1, 10, NULL, 3, 4, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('F', '/F3 end: a stopper''s end (ended_by 3) that completed', 'REFUSE perennial_task_run_ends_stop_ends_cancelled',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 3, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('F', '/F3 end: the code''s stop (ended_by 6) that failed', 'REFUSE perennial_task_run_ends_stop_ends_cancelled',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 1, 1, 1, 19, NULL, 2, 6, 1, 1, 'x', NULL, NULL)$q$);
SELECT ddl_case('F', '/F3 end: seat end code 20 on a worker''s own end (ended_by 1)', 'REFUSE perennial_task_run_ends_stop_ends_cancelled',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 1, 1, 1, 20, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);

-- seat end codes 24, 25 (attempts and wake-ups), 23 (task run ends only), 26 (wake-ups only)
SELECT ddl_case('F', 'end: seat end code 26 (a wake-up code)', 'REFUSE perennial_task_run_ends_ended_how_known',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 9, NULL, 1, 1, 1, 26, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('F', 'end: seat end code 24 (seat occupant lease expired, exit 83)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 10, 9, 1, 1, 1, 24, 1, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('F', 'end: seat end code 25 (a seat defect)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 11, 9, 1, 1, 1, 25, 1, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('F', 'end: seat end code 23 (the stored input does not decode)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 18, NULL, 1, 1, 1, 23, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('F', 'superseded attempt: seat end code 25', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 11, 9, 1, 1, 25, 1, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('F', 'superseded attempt: seat end code 23 (never retried)', 'REFUSE perennial_task_run_superseded_attempts_ended_how_known',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 18, NULL, 1, 1, 23, NULL, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('F', 'wake-up: seat end code 26 (a failed database call) with an exit', 'REFUSE perennial_workflow_run_wake_ups_exit_by_seat_end',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 26, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('F', 'wake-up: seat end code 24', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 24, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('F', 'wake-up: seat end code 25', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 25, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('F', 'wake-up: seat end code 23 (an attempt code)', 'REFUSE perennial_workflow_run_wake_ups_how_known',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 23, NULL, 3, perennial_mint_span_id())$q$);

-- quarantine reasons 9 (WAKE_UP_END_NOT_RECORDED) and 10 (NEW_SEGMENT_VERSION_NOT_REGISTERED)
SELECT ddl_case('F', 'run: quarantined, reason 9', 'ACCEPT',
    ddl_run_sql(3, 'NULL', '9', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('F', 'run: quarantined, reason 10', 'ACCEPT',
    ddl_run_sql(3, 'NULL', '10', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('F', 'run: quarantined, reason 13 (END_HOOK_TARGET_NOT_IN_CALLABLE_DEFINITIONS, 16 is unknown, part J)', 'ACCEPT',
    ddl_run_sql(3, 'NULL', '13', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('F', 'run: quarantined while ending, reason 9', 'ACCEPT',
    ddl_run_sql(5, 'NULL', '9', '9', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('F', 'run: quarantined while ending, reason 10 (state 3 only)', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run_sql(5, 'NULL', '10', '9', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('F', 'run: quarantined while paused, reason 9', 'ACCEPT',
    ddl_run_sql(6, '1', '9', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));

-- a step that fails before its task run or child run exists (state 5, no task run, no child id), with its
-- error on its row
CREATE FUNCTION ddl_failed_step_sql(p_kind int) RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_steps (workflow_run_id, span_id, wake_up_span_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids, outcome_error_code_id, envelope)
    VALUES (uuidv7(), perennial_mint_span_id(), perennial_mint_span_id(), NULL, NULL, uuidv7(), NULL, NULL, NULL, now(), NULL, NULL, NULL, 7, 3, NULL, 1, NULL, NULL, NULL, NULL, %s, 5, 3, NULL, NULL, NULL, NULL, 19, '\x03'::bytea)$f$, p_kind)
$$;
SELECT ddl_case('F', 'step: a queued task call refused at the call (STEP_INPUT_REFUSED): state 5, no task run', 'ACCEPT',
    ddl_failed_step_sql(1));
SELECT ddl_case('F', 'step: a child that cannot start (CHILD_DEPTH_LIMIT_REACHED; removes CHILD_RUN_LIMIT_BUSY): state 5, no child id', 'ACCEPT',
    ddl_failed_step_sql(4));
SELECT ddl_case('F', 'step: a publish over the stored-value limit (VALUE_TOO_LARGE_TO_PUBLISH): state 5', 'ACCEPT',
    ddl_failed_step_sql(8));
SELECT ddl_case('F', 'step: a failed step with no error on its row and no task run', 'REFUSE perennial_workflow_run_steps_failed_has_error',
    replace(ddl_failed_step_sql(1), $x$, 19, '\x03'::bytea)$x$, ', NULL, NULL)'));
SELECT ddl_case('F', 'step: an envelope with no error code on a failed step', 'REFUSE perennial_workflow_run_steps_value_home',
    replace(ddl_failed_step_sql(1), $x$, 19, '\x03'::bytea)$x$, $x$, NULL, '\x03'::bytea)$x$));
SELECT ddl_case('F', 'step: an error on the row of a step whose task run holds it', 'REFUSE perennial_workflow_run_steps_value_home',
    replace(ddl_failed_step_sql(1), 'perennial_mint_span_id(), NULL, NULL, uuidv7()', 'perennial_mint_span_id(), uuidv7(), NULL, uuidv7()'));

-- operator commands
SELECT ddl_case('F', 'operator command: pause, applied', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES ('00000000-0000-7000-8000-00000000f501', uuidv7(), NULL, now(), NULL, NULL, 1, 1, NULL, 'maintenance')$q$);
SELECT ddl_case('F', 'operator command: task run cancel, stop requested', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 9, 2, NULL, 'stuck job')$q$);
SELECT ddl_case('F', 'operator command: rerun, created, the new task run in the detail', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 10, 3, '\x0123456789abcdef0123456789abcdef'::bytea, 'retry by hand')$q$);
SELECT ddl_case('F', 'operator command: a second row of the same command id', 'REFUSE perennial_operator_commands_pkey',
    $q$INSERT INTO perennial_operator_commands VALUES ('00000000-0000-7000-8000-00000000f501', uuidv7(), NULL, now(), NULL, NULL, 1, 1, NULL, 'maintenance')$q$);
SELECT ddl_case('F', 'operator command: a rerun without the new task run', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 10, 3, NULL, 'retry by hand')$q$);
SELECT ddl_case('F', 'operator command: a pause answered stop requested', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 1, 2, NULL, 'maintenance')$q$);
SELECT ddl_case('F', 'operator command: kind 12 (the rerun of a workflow run) answered applied (1): a rerun answers 3', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 12, 1, NULL, 'maintenance')$q$);
SELECT ddl_case('F', 'operator command: an empty operator reason', 'REFUSE perennial_operator_commands_reason_length',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 1, 1, NULL, '')$q$);
SELECT ddl_case('F', 'operator command: an operator reason of 1,025 bytes', 'REFUSE perennial_operator_commands_reason_length',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 1, 1, NULL, repeat('r', 1025))$q$);
SELECT ddl_case('F', 'operator command: no operator reason', 'REFUSE not_null:operator_reason',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 1, 1, NULL, NULL)$q$);

-- the declared maximum lag of a feed reader
SELECT ddl_case('F', 'feed reader: maximum lag 30 days', 'ACCEPT',
    $q$INSERT INTO perennial_feed_readers VALUES (1, 0, now(), interval '30 days', 'reader-a')$q$);
SELECT ddl_case('F', 'feed reader: maximum lag 1 minute (lower bound)', 'ACCEPT',
    $q$INSERT INTO perennial_feed_readers VALUES (5, 0, now(), interval '1 minute', 'reader-min')$q$);
SELECT ddl_case('F', 'feed reader: maximum lag 30 seconds (below 1 minute)', 'REFUSE perennial_feed_readers_max_lag_range',
    $q$INSERT INTO perennial_feed_readers VALUES (2, 0, now(), interval '30 seconds', 'reader-b')$q$);
SELECT ddl_case('F', 'feed reader: maximum lag 31 days (30-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_feed_readers VALUES (3, 0, now(), interval '31 days', 'reader-c')$q$);
SELECT ddl_case('F', 'feed reader: no maximum lag', 'REFUSE not_null:max_lag',
    $q$INSERT INTO perennial_feed_readers VALUES (4, 0, now(), NULL, 'reader-d')$q$);

-- the typed shape of the jsonb column child_processes of perennial_worker_states (the probation
-- column is retired)
CREATE FUNCTION ddl_worker_state_sql(p_worker int, p_child text) RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_worker_states (worker_id, snapshot_at, hostname, pid, processes, max_claim_batch,
    max_claim_per_worker, cluster_wide_cap, queues, queue_priorities, queue_max_concurrency, recovery_config,
    tasks_running, tasks_claimed, memory_usage_mb, memory_percent, cpu_percent, children_memory_mb, worker_started_at,
    slots_down, class_capacity, telemetry, profile_name, child_processes, tasks_without_body)
    VALUES (%s, '2026-12-05 00:00:00+00', 'h', 1, 4, 10, 100, NULL, '{default}', '{}', '{}', '{}', 0, 0, NULL, NULL,
    NULL, NULL, '2026-12-05 00:00:00+00', '[]', '{}', '{}', 'default', %s, '{"v": 1, "first": [], "total": 0}')$f$,
    p_worker, p_child)
$$;
SELECT ddl_case('F', 'worker snapshot: the CHECK probation_shape is dropped with its column', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF EXISTS (SELECT 1 FROM ddl_check_rules()
                   WHERE conname IN ('perennial_worker_states_probation_shape')) THEN
            RAISE check_violation USING CONSTRAINT = 'probation_shape_still_present';
        END IF;
    END $d$$q$);
SELECT ddl_case('F', 'worker snapshot: child processes as an array that holds "v" (probation is retired) (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state_sql(312, $x$'["v"]'$x$));
SELECT ddl_case('F', 'worker snapshot: child processes in the untyped form (a list) (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state_sql(313, $x$'[]'$x$));
SELECT ddl_case('F', 'worker snapshot: child processes without its shape version (probation is retired) (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state_sql(314, $x$'{"first": [], "total": 0}'$x$));
SELECT ddl_case('F', 'worker snapshot: child processes over 2,097,152 bytes (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state_sql(315,
                         format('%L', '{"v": 1, "x": "' || repeat('a', 2097152) || '"}')));
SELECT ddl_case('F', 'worker snapshot: child processes in shape version 2, 100 listed of a total of 2,000, each holding the suspects of one incident (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state_sql(316, quote_literal(jsonb_build_object('v', 2, 'first', (SELECT jsonb_agg(jsonb_build_object(
        'kind', 'SEAT_PROCESS', 'child_process_id', g, 'mode', 'SHARED_ASYNC', 'seats_used', 20, 'seats_total', 20,
        'state', jsonb_build_object('kind', 'HOLDS_SUSPECTS', 'incident_id', g))) FROM generate_series(1, 100) g),
        'total', 2000)::text)));

-- the engine's public error code names fit the registry (unique, 1 to 255 bytes)
SELECT ddl_case('F', 'error codes: the public names of the engine codes', 'ACCEPT',
    $q$INSERT INTO perennial_error_codes VALUES (901, 'ATTEMPT_LOST_AT_WORKER_SHUTDOWN'), (902, 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS'),
       (903, 'ATTEMPT_LOST_WITH_WORKER'), (904, 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS'),
       (905, 'ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED'), (906, 'DEADLINE_PASSED_BEFORE_ATTEMPT'),
       (907, 'ATTEMPT_LOST_SEAT_LEASE_EXPIRED'), (908, 'ATTEMPT_LOST_SEAT_DEFECT'), (909, 'NEIGHBOUR_STUCK'),
       (910, 'INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT'), (911, 'TASK_BLOCKED_EVENT_LOOP'), (912, 'TASK_STUCK'),
       (913, 'STORED_INPUT_UNREADABLE'), (914, 'CHILD_RUN_LIMIT_BUSY'), (915, 'CHILD_DEPTH_LIMIT_REACHED'),
       (916, 'CHILD_VERSION_NOT_REGISTERED'), (917, 'STEP_INPUT_REFUSED'), (918, 'VALUE_TOO_LARGE_TO_PUBLISH'),
       (919, 'INLINE_STEP_STOPPED_BY_DATABASE_FAILURE')$q$);
SELECT ddl_case('F', 'error codes: a name is registered once (a second TASK_STUCK is refused)', 'REFUSE perennial_error_codes_code_key',
    $q$INSERT INTO perennial_error_codes VALUES (920, 'TASK_STUCK')$q$);
-- a code is 1 to 64 bytes of A-Z, 0-9 and _ (the wire form of a feed event holds every registered code)
SELECT ddl_case('F', 'error codes: 64 bytes of A-Z, 0-9 and _', 'ACCEPT',
    $q$INSERT INTO perennial_error_codes VALUES (921, repeat('A', 60) || '_Z09')$q$);
SELECT ddl_case('F', 'error codes: 65 bytes', 'REFUSE perennial_error_codes_code_shape',
    $q$INSERT INTO perennial_error_codes VALUES (922, repeat('A', 65))$q$);
SELECT ddl_case('F', 'error codes: empty', 'REFUSE perennial_error_codes_code_shape',
    $q$INSERT INTO perennial_error_codes VALUES (923, '')$q$);
SELECT ddl_case('F', 'error codes: a lower case letter', 'REFUSE perennial_error_codes_code_shape',
    $q$INSERT INTO perennial_error_codes VALUES (924, 'My_code')$q$);
SELECT ddl_case('F', 'error codes: a hyphen', 'REFUSE perennial_error_codes_code_shape',
    $q$INSERT INTO perennial_error_codes VALUES (925, 'RATE-LIMITED')$q$);
SELECT ddl_case('F', 'error codes: a trailing line feed', 'REFUSE perennial_error_codes_code_shape',
    $q$INSERT INTO perennial_error_codes VALUES (926, E'RATE_LIMITED\n')$q$);

------------------------------------------------------------------------------------------------------------------------
-- Part G: the CHECKs of. test suite.
------------------------------------------------------------------------------------------------------------------------

-- A graph or durable workflow run with the facts as parameters: state, form, build stage, shape, origin,
-- parent, key, pause reason and pause event seq, quarantine reason. Every column named. no on_error
-- ; origin 2 names schedule 1; a quarantined run has its feed position.
CREATE FUNCTION ddl_run52_sql(p_state int, p_form int, p_build text, p_shape text, p_origin text,
                              p_parent boolean, p_key boolean, p_pause text, p_pause_seq text, p_quarantine text,
                              p_fired_by text DEFAULT NULL, p_skipped text DEFAULT NULL,
                              p_fire_command text DEFAULT 'NULL')
RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, fire_command_id, skipped_before, fired_by, state_change_seq, run_trace_id, run_span_id)
    SELECT u, %s, %s, u, %s, NULL, NULL, NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, NULL, NULL, %s, %s, %s, NULL, NULL, NULL, 1, %s, %s, 0, 0, 1, %s, %s, NULL, NULL, NULL, NULL, %s, %s, %s, %s, NULL, %s, %s, 1, 0, 0, 1, %s, %s, NULL, NULL, 3, '\x00', NULL, %s, %s, NULL, %s, %s, %s, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$f$, CASE WHEN p_parent THEN 'uuidv7()' ELSE 'u' END, CASE WHEN p_parent THEN 'uuidv7()' ELSE 'NULL' END, CASE WHEN p_key THEN 'u' ELSE 'NULL' END, p_pause_seq, CASE WHEN p_quarantine <> 'NULL' THEN '7' ELSE 'NULL' END, CASE WHEN p_quarantine <> 'NULL' THEN 'now()' ELSE 'NULL' END, p_shape, CASE WHEN p_parent THEN '1' ELSE 'NULL' END, CASE WHEN p_form = 2 THEN '1' ELSE 'NULL' END, CASE WHEN p_form = 2 THEN '0' ELSE 'NULL' END, CASE WHEN p_origin = '2' THEN '1' ELSE 'NULL' END, p_state, p_pause, p_quarantine, p_form, CASE WHEN p_parent THEN '1' ELSE '0' END, p_build, p_origin, CASE WHEN p_key THEN '''k''' ELSE 'NULL' END, CASE WHEN p_quarantine <> 'NULL' THEN '''\x00''' ELSE 'NULL' END, p_fire_command, coalesce(p_skipped, CASE WHEN p_origin = '2' THEN '0' ELSE 'NULL' END), coalesce(p_fired_by, CASE WHEN p_origin = '2' THEN '1' ELSE 'NULL' END))
$$;
-- A task run with every column named; p_key_digest and p_key_text as SQL literals.
CREATE FUNCTION ddl_task_run52_sql(p_key_digest text, p_key_text text, p_input text DEFAULT $x$'\x00'$x$) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text)
    VALUES (uuidv7(), NULL, NULL, NULL, uuidv7(), %s, NULL, NULL, NULL, now(), now(), NULL, 1, 1, 1, NULL, NULL, NULL, NULL, 50, 3, 1, 1, NULL, 1, %s, NULL, %s)$f$, p_key_digest, p_input, CASE WHEN p_key_text = 'NULL' THEN 'NULL' ELSE 'convert_to(' || p_key_text || ', ''UTF8'')' END)
$$;
-- A worker snapshot with its two jsonb columns as SQL literals.
CREATE FUNCTION ddl_worker_state52_sql(p_worker int, p_child text, p_without_body text) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_worker_states (worker_id, snapshot_at, hostname, pid, processes, max_claim_batch,
    max_claim_per_worker, cluster_wide_cap, queues, queue_priorities, queue_max_concurrency, recovery_config,
    tasks_running, tasks_claimed, memory_usage_mb, memory_percent, cpu_percent, children_memory_mb, worker_started_at,
    slots_down, class_capacity, telemetry, profile_name, child_processes, tasks_without_body)
    VALUES (%s, '2026-12-05 00:00:00+00', 'h', 1, 4, 10, 100, NULL, '{default}', '{}', '{}', '{}', 0, 0, NULL, NULL,
    NULL, NULL, '2026-12-05 00:00:00+00', '[]', '{}', '{}', 'default', %s, %s)$f$,
    p_worker, p_child, p_without_body)
$$;
-- The largest shapes that the caps of API allow (as snapshot_sizes_v52.sql builds them: every value at its
-- widest form, every list at its cap).
CREATE FUNCTION ddl_snap_ts() RETURNS text LANGUAGE sql AS $$ SELECT '2026-12-05T23:59:59.999999+00:00' $$;
CREATE FUNCTION ddl_snap_capped(p jsonb) RETURNS jsonb LANGUAGE sql AS $$ SELECT jsonb_build_object('first', p, 'total', 2147483647) $$;
CREATE FUNCTION ddl_snap_child_processes_max() RETURNS text LANGUAGE sql AS $$
    SELECT quote_literal(jsonb_build_object('v', 1,
        'child_process_groups', (SELECT jsonb_agg(jsonb_build_object('mode', m, 'child_processes', 2147483647,
            'seats_used', 2147483647, 'seats_total', 2147483647)) FROM unnest(ARRAY['ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD']) m),
        'stuck_draining_child_processes', ddl_snap_capped((SELECT jsonb_agg(jsonb_build_object('child_process_id', 2147483647,
            'mode', 'SHARED_THREAD', 'draining_since', ddl_snap_ts(), 'kill_at', ddl_snap_ts(),
            'stuck', ddl_snap_capped((SELECT jsonb_agg(jsonb_build_object('kind', 'STUCK_WAKE_UP',
                'workflow_run_id', gen_random_uuid()::text, 'generation', 9223372036854775807, 'stuck_since', ddl_snap_ts(),
                'cause', 'STOP_REQUEST')) FROM generate_series(1, 100))),
            'others_left', 2147483647)) FROM generate_series(1, 100))),
        'killed_exit_not_seen', ddl_snap_capped((SELECT jsonb_agg(jsonb_build_object('child_process_id', 2147483647,
            'killed_at', ddl_snap_ts(), 'kill_cause', 'BLOCKED_EVENT_LOOP')) FROM generate_series(1, 100))))::text) $$;

-- the task names without a body on the claiming worker
SELECT ddl_case('G', 'worker snapshot: 100 task names without a body (the cap) (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state52_sql(401, $x$'{"v": 1}'$x$,
        format('%L', '{"v": 1, "first": [' || (SELECT string_agg('2147483647', ', ') FROM generate_series(1, 100)) || '], "total": 2147483647}')));
SELECT ddl_case('G', 'worker snapshot: 101 task names without a body (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state52_sql(402, $x$'{"v": 1}'$x$,
        format('%L', '{"v": 1, "first": [' || (SELECT string_agg('1', ', ') FROM generate_series(1, 101)) || '], "total": 101}')));
SELECT ddl_case('G', 'worker snapshot: the list of task names as a bare array (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state52_sql(403, $x$'{"v": 1}'$x$, $x$'[1, 2]'$x$));
SELECT ddl_case('G', 'worker snapshot: no list of task names (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state52_sql(404, $x$'{"v": 1}'$x$, 'NULL'));

-- the largest snapshot that the caps of API allow fits; a column over its measured bound does not
SELECT ddl_case('G', 'worker snapshot: child processes at the caps of API (measured 2,005,387 bytes; the probation column is retired) (removed: the 0.8.2 and jsonb columns of the worker snapshot)', 'REFUSE undefined_column:processes',
    ddl_worker_state52_sql(405, ddl_snap_child_processes_max(), $x$'{"v": 1, "first": [], "total": 0}'$x$));

-- the one registered row of cluster settings. Columns: registered_at, stored_value_limit,
-- registered_by, cluster_cap, worker_snapshot_days, incident_record_days, request_record_days.
SELECT ddl_case('G', 'cluster settings: one row', 'ACCEPT',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 1, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: a second row', 'REFUSE perennial_cluster_settings_one_row',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 2, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: a stored-value limit of 1,023 bytes', 'REFUSE perennial_cluster_settings_stored_value_limit_range',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1023, 1, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: a stored-value limit above STORED_VALUE_MAXIMUM', 'REFUSE perennial_cluster_settings_stored_value_limit_range',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 268435457, 1, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: at most, with no bytes', 'REFUSE perennial_cluster_settings_stored_value_limit_with_its_kind',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, NULL, 1, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: the largest storable value, with bytes', 'REFUSE perennial_cluster_settings_stored_value_limit_with_its_kind',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 2, 1048576, 1, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: a kind of the stored-value limit that no build knows', 'REFUSE perennial_cluster_settings_stored_value_limit_kind_known',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 3, NULL, 1, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: a request record window of 0 days', 'REFUSE perennial_cluster_settings_windows_range',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 1, NULL, 30, 30, 0, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: a request record window of 1,826 days', 'REFUSE perennial_cluster_settings_windows_range',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 1, NULL, 30, 30, 1826, 30, gen_random_uuid())$q$);
SELECT ddl_case('G', 'cluster settings: a rule for suspected tasks that no build knows', 'REFUSE perennial_cluster_settings_suspected_tasks_known',
    $q$UPDATE perennial_cluster_settings SET suspected_tasks = 3$q$);
SELECT ddl_case('G', 'cluster settings: suspected tasks keep their process', 'ACCEPT',
    $q$UPDATE perennial_cluster_settings SET suspected_tasks = 2$q$);
SELECT ddl_case('G', 'cluster settings: suspected tasks run alone', 'ACCEPT',
    $q$UPDATE perennial_cluster_settings SET suspected_tasks = 1$q$);
SELECT ddl_case('G', 'cluster settings: no registrant', 'REFUSE not_null:registered_by',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, NULL, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);

-- the one row of the caller command sweep mark
SELECT ddl_case('G', 'sweep mark: one row (removed: the two sweep mark tables)', 'REFUSE undefined_table:perennial_caller_command_sweep_mark',
    $q$INSERT INTO perennial_caller_command_sweep_mark VALUES ('-infinity')$q$);
SELECT ddl_case('G', 'sweep mark: a second row (removed: the two sweep mark tables)', 'REFUSE undefined_table:perennial_caller_command_sweep_mark',
    $q$INSERT INTO perennial_caller_command_sweep_mark VALUES (now())$q$);

-- the key text of a keyed task run
SELECT ddl_case('G', 'task run: keyed, with its key text', 'ACCEPT', ddl_task_run52_sql('uuidv7()', $x$'order-1'$x$));
SELECT ddl_case('G', 'task run: a key text without its key', 'REFUSE perennial_task_runs_key_text_pair', ddl_task_run52_sql('NULL', $x$'order-1'$x$));
SELECT ddl_case('G', 'task run: a key without its key text', 'REFUSE perennial_task_runs_key_text_pair', ddl_task_run52_sql('uuidv7()', 'NULL'));
SELECT ddl_case('G', 'task run: a key text of 256 bytes', 'ACCEPT', ddl_task_run52_sql('uuidv7()', $x$repeat('k', 256)$x$));
SELECT ddl_case('G', 'task run: an empty key text', 'REFUSE perennial_task_runs_key_text_pair', ddl_task_run52_sql('uuidv7()', $x$''$x$));
SELECT ddl_case('G', 'task run: a key text of 255 bytes', 'ACCEPT', ddl_task_run52_sql('uuidv7()', $x$repeat('k', 255)$x$));
-- with one key model for workflow runs (1 to 255 bytes, set with the key)
SELECT ddl_case('G', 'run: a key text of 256 bytes', 'ACCEPT',
    replace(ddl_run52_sql(1, 2, 'NULL', 'NULL', '1', false, true, 'NULL', 'NULL', 'NULL'), $x$'k'$x$, $x$convert_to(repeat('k', 256), 'UTF8')$x$));
SELECT ddl_case('G', 'run: a key without its key text', 'REFUSE perennial_workflow_runs_key_text_pair',
    replace(ddl_run52_sql(1, 2, 'NULL', 'NULL', '1', false, true, 'NULL', 'NULL', 'NULL'), $x$'k'$x$, 'NULL'));

-- the kind of a task name; a database step task has no queue and no mode
SELECT ddl_case('G', 'task name: a queued task with its queue, mode, options and registrant', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (501, 1, 7, NULL, 1, 1, 2, NULL, 'g.task.queued', 1)$q$);
SELECT ddl_case('G', 'task name: a database step task with no queue and no mode', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (502, 1, 7, NULL, NULL, 2, NULL, NULL, 'g.task.database_step', NULL)$q$);
SELECT ddl_case('G', 'task name: a database step task with a queue', 'REFUSE perennial_task_names_shape_by_kind',
    $q$INSERT INTO perennial_task_names VALUES (503, 1, 7, NULL, 1, 2, NULL, NULL, 'g.task.bad1', NULL)$q$);
SELECT ddl_case('G', 'task name: a queued task with no queue', 'REFUSE perennial_task_names_shape_by_kind',
    $q$INSERT INTO perennial_task_names VALUES (504, 1, 7, NULL, NULL, 1, 2, NULL, 'g.task.bad2', 1)$q$);
SELECT ddl_case('G', 'task name: kind 3', 'REFUSE perennial_task_names_shape_by_kind',
    $q$INSERT INTO perennial_task_names VALUES (505, 1, 7, NULL, NULL, 3, NULL, NULL, 'g.task.bad3', 1)$q$);
SELECT ddl_case('G', 'task name: no options', 'REFUSE not_null:options_id',
    $q$INSERT INTO perennial_task_names VALUES (506, NULL, 7, NULL, 1, 1, 2, NULL, 'g.task.bad4', 1)$q$);
SELECT ddl_case('G', 'task name: no registrant', 'REFUSE not_null:registered_by',
    $q$INSERT INTO perennial_task_names VALUES (507, 1, NULL, NULL, 1, 1, 2, NULL, 'g.task.bad5', 1)$q$);
SELECT ddl_case('G', 'task name: a queued task with no retention class', 'REFUSE perennial_task_names_shape_by_kind',
    $q$INSERT INTO perennial_task_names VALUES (508, 1, 7, NULL, 1, 1, 2, NULL, 'g.task.bad6', NULL)$q$);
SELECT ddl_case('G', 'task name: a database step task with a retention class', 'REFUSE perennial_task_names_shape_by_kind',
    $q$INSERT INTO perennial_task_names VALUES (509, 1, 7, NULL, NULL, 2, NULL, NULL, 'g.task.bad7', 1)$q$);
-- where the attempts of a shared task run: the facts of each placement, and the counts that go with it
SELECT ddl_case('G', 'task name: on test, with the attempts that it owes', 'ACCEPT',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, tests_owed, tests_open, incident_streak) VALUES (9401, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9401', 2, now(), 32, 2, 6)$q$);
SELECT ddl_case('G', 'task name: found as a culprit, with its run', 'ACCEPT',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, found_by, found_in_task_run_id, runs_without_crash) VALUES (9402, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9402', 3, now(), 1, uuidv7(), 5)$q$);
SELECT ddl_case('G', 'task name: alone by an operator, with a reason', 'ACCEPT',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, placed_reason) VALUES (9403, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9403', 4, now(), repeat('r', 1024))$q$);
SELECT ddl_case('G', 'task name: a placement that no build knows', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at) VALUES (9404, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9404', 5, now())$q$);
SELECT ddl_case('G', 'task name: a database step task on test', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at) VALUES (9405, 1, 7, NULL, 2, NULL, NULL, NULL, 'g.task.place9405', 2, now())$q$);
SELECT ddl_case('G', 'task name: shares a process, with a time of placement', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at) VALUES (9406, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9406', 1, now())$q$);
SELECT ddl_case('G', 'task name: on test, with no time of placement', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement) VALUES (9407, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9407', 2)$q$);
SELECT ddl_case('G', 'task name: found as a culprit, with no cause', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, found_in_task_run_id) VALUES (9408, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9408', 3, now(), uuidv7())$q$);
SELECT ddl_case('G', 'task name: found as a culprit, with no run', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, found_by) VALUES (9409, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9409', 3, now(), 1)$q$);
SELECT ddl_case('G', 'task name: found as a culprit by a cause that no build knows', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, found_by, found_in_task_run_id) VALUES (9410, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9410', 3, now(), 5, uuidv7())$q$);
SELECT ddl_case('G', 'task name: alone by an operator, with no reason', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at) VALUES (9411, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9411', 4, now())$q$);
SELECT ddl_case('G', 'task name: alone by an operator, with an empty reason', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, placed_reason) VALUES (9412, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9412', 4, now(), '')$q$);
SELECT ddl_case('G', 'task name: alone by an operator, with a reason of 1,025 bytes', 'REFUSE perennial_task_names_placement_facts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, placed_reason) VALUES (9413, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9413', 4, now(), repeat('r', 1025))$q$);
SELECT ddl_case('G', 'task name: on test, and owes 33 attempts', 'REFUSE perennial_task_names_placement_counts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, tests_owed) VALUES (9414, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9414', 2, now(), 33)$q$);
SELECT ddl_case('G', 'task name: shares a process, and owes an attempt', 'REFUSE perennial_task_names_placement_counts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, tests_owed) VALUES (9415, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9415', 1)$q$);
SELECT ddl_case('G', 'task name: fewer than no open attempts alone', 'REFUSE perennial_task_names_placement_counts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, tests_open) VALUES (9416, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9416', -1)$q$);
SELECT ddl_case('G', 'task name: a streak of 7 incidents', 'REFUSE perennial_task_names_placement_counts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, incident_streak) VALUES (9417, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9417', 7)$q$);
SELECT ddl_case('G', 'task name: on test, with a count of runs without a crash', 'REFUSE perennial_task_names_placement_counts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, runs_without_crash) VALUES (9418, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9418', 2, now(), 1)$q$);
SELECT ddl_case('G', 'task name: found as a culprit, with fewer than no runs without a crash', 'REFUSE perennial_task_names_placement_counts',
    $q$INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, run_limit_scope, retention_class_id, name, placement, placed_at, found_by, found_in_task_run_id, runs_without_crash) VALUES (9419, 1, 7, 1, 1, 2, NULL, 1, 'g.task.place9419', 3, now(), 1, uuidv7(), -1)$q$);
SELECT ddl_case('G', 'workflow version: no retention class', 'REFUSE not_null:retention_class_id',
    $q$INSERT INTO perennial_workflow_versions VALUES (508, 1, NULL, NULL, 1, 50, 101, 2, NULL, 2, NULL, NULL, perennial_now(), NULL)$q$);

-- the pause reason of a parent's cascade; the pause event pointer; the inbox items of a cascade
SELECT ddl_case('G', 'run: paused by the parent (reason 3), with its pause event', 'ACCEPT',
    ddl_run52_sql(2, 2, 'NULL', 'NULL', '3', true, false, '3', '11', 'NULL'));
SELECT ddl_case('G', 'run: pause reason 5 (unknown; 4 is a run''s pause)', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run52_sql(2, 2, 'NULL', 'NULL', '1', false, false, '5', '11', 'NULL'));
SELECT ddl_case('G', 'run: paused without its pause event', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run52_sql(2, 2, 'NULL', 'NULL', '1', false, false, '1', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: active with a pause event', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run52_sql(1, 2, 'NULL', 'NULL', '1', false, false, 'NULL', '11', 'NULL'));
SELECT ddl_case('G', 'run: quarantined while paused keeps its pause event', 'ACCEPT',
    ddl_run52_sql(6, 2, 'NULL', 'NULL', '1', false, false, '1', '11', '7'));
SELECT ddl_case('G', 'inbox: the parent''s pause (command 9)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 8, NULL, NULL)$q$);
SELECT ddl_case('G', 'inbox: the parent''s resume (command 10)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 7, NULL, NULL)$q$);
SELECT ddl_case('G', 'inbox: command 11 (end requested) is retired', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 11, NULL, NULL)$q$);
SELECT ddl_case('G', 'inbox: the parent''s pause with an ending policy', 'REFUSE perennial_workflow_run_inbox_policy_by_command',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 8, NULL, 1)$q$);

-- a graph awaiting its build has no shape; reason 11 in state 3 only. no on_error
SELECT ddl_case('G', 'run: a scheduled graph awaiting its build (no shape; origin 2 names its schedule)', 'ACCEPT',
    ddl_run52_sql(1, 1, '2', 'NULL', '2', false, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: the on_error of a graph is retired: no column on_error', 'REFUSE undefined_column:on_error',
    $q$INSERT INTO perennial_workflow_runs (on_error) VALUES (1)$q$);
SELECT ddl_case('G', 'run: a graph awaiting its build with a shape', 'REFUSE perennial_workflow_runs_graph_facts_by_form',
    ddl_run52_sql(1, 1, '2', '1', '2', false, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: a built graph needs no on_error (retired)', 'ACCEPT',
    ddl_run52_sql(1, 1, '1', '1', '1', false, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: a built graph with its shape (on_error retired)', 'ACCEPT',
    ddl_run52_sql(1, 1, '1', '1', '1', false, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: quarantined, reason 11 (GRAPH_BUILD_REFUSED), awaiting its build', 'ACCEPT',
    ddl_run52_sql(3, 1, '2', 'NULL', '2', false, false, 'NULL', 'NULL', '11'));
SELECT ddl_case('G', 'run: quarantined while ending, reason 11', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run_sql(5, 'NULL', '11', '9', 'now()', '1', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: quarantined while paused, reason 11', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run_sql(6, '1', '11', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));

-- the origin of a workflow run
SELECT ddl_case('G', 'run: a child start (origin 3) with its parent', 'ACCEPT',
    ddl_run52_sql(1, 2, 'NULL', 'NULL', '3', true, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: a child (a parent) with origin 1', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run52_sql(1, 2, 'NULL', 'NULL', '1', true, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: origin 3 with no parent', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run52_sql(1, 2, 'NULL', 'NULL', '3', false, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: a schedule fire with an idempotency key', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run52_sql(1, 2, 'NULL', 'NULL', '2', false, true, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: origin 4', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run52_sql(1, 2, 'NULL', 'NULL', '4', false, false, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('G', 'run: no origin', 'REFUSE not_null:origin',
    ddl_run52_sql(1, 2, 'NULL', 'NULL', 'NULL', false, false, 'NULL', 'NULL', 'NULL'));

-- the caller's window for workflow keys too
SELECT ddl_case('G', 'key: a workflow key with a 30-day window', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '30 days', 2, 1, NULL)$q$);
SELECT ddl_case('G', 'key: a workflow key with a window of 30 days and 1 microsecond (30-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '30 days 0.000001 second', 2, 1, NULL)$q$);

-- seat end 26 on a superseded attempt
SELECT ddl_case('G', 'superseded attempt: seat end code 26 (a wake-up code)', 'REFUSE perennial_task_run_superseded_attempts_ended_how_known',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 2, NULL, 1, 1, 26, NULL, 1, 1, NULL, NULL)$q$);

-- a failed end with a cut message and no data stores the counts in error_data
SELECT ddl_case('G', 'end: failed, a cut message, error data with the cut count only', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 1, 1, 1, 19, NULL, 2, 1, 1, 1, repeat('x', 65536), NULL, '\x01ff')$q$);
SELECT ddl_case('G', 'end: completed with error data (the counts belong to a failed end)', 'REFUSE perennial_task_run_ends_error_data_by_outcome',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, NULL, '\x01ff')$q$);

-- the child process exit of an attempt and of a wake-up
SELECT ddl_case('G', 'end: crashed alone (8), killed by signal 11', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, 11, 1, 1, 1, 8, 1, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: crashed alone (8), exit code 3 (any value)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, 3, 1, 1, 1, 8, 3, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: crashed alone (8) with no exit', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, NULL, 1, 1, 1, 8, NULL, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: the body''s own end (19) with an exit', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, 9, 1, 1, 1, 19, 1, 1, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: stopped at a stop request (20), its isolated seat killed', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 1, 9, 1, 1, 1, 20, 1, 3, 3, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: stopped at a stop request (20), no exit', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 1, NULL, 1, 1, 1, 20, NULL, 3, 3, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: its timeout had passed (9) when a draining kill ended its child, with the exit of the kill', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, 9, 1, 1, 1, 9, 1, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'superseded attempt: its timeout had passed (9) when a draining kill ended its child, with the exit of the kill', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 7, 9, 1, 1, 9, 1, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('G', 'wake-up: its time limit had passed on a shared seat (17) when a draining kill ended its child, with the exit of the kill', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 17, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('G', 'end: an inline attempt whose end a failed database call left unwritten (27) with an exit', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 2, 9, 1, 1, 1, 27, 1, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: an exit that was not seen (5) with a value', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, 9, 1, 1, 1, 14, 5, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: another exit code (3) without its value', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, NULL, 1, 1, 1, 8, 3, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: exit kind 6', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, 1, 1, 1, 1, 8, 6, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: an exit value without its kind', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, 9, 1, 1, 1, 14, NULL, 2, 2, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'end: an exit on an end with no attempt (a deadline expiry)', 'REFUSE perennial_task_run_ends_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 3, 9, 1, NULL, NULL, NULL, 1, 4, 5, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('G', 'superseded attempt: lost with its shared child process (11), the core stopped (exit 80)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 7, 80, 1, 1, 11, 2, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('G', 'superseded attempt: lost with its shared child process (11), no exit', 'REFUSE perennial_task_run_superseded_attempts_exit_by_seat_end',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 7, NULL, 1, 1, 11, NULL, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('G', 'wake-up: stuck (14), its kill not seen (5)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 14, 5, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('G', 'wake-up: a protocol violation (4) on a seat defect (25)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 25, 4, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('G', 'wake-up: suspended (1) with an exit', 'REFUSE perennial_workflow_run_wake_ups_exit_by_seat_end',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, 9, 1, 1, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('G', 'wake-up: seat occupant lease expired (24), exit 83 not stored', 'REFUSE perennial_workflow_run_wake_ups_exit_by_seat_end',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 24, NULL, 3, perennial_mint_span_id())$q$);

-- the stored-value CHECKs carry STORED_VALUE_MAXIMUM, or STORED_VALUE_MAXIMUM + STORED_VALUE_WRAPPER_MARGIN on a
-- wrapper column; one real refusal of a value one byte over the bound (a progress value, the smallest table)
SELECT ddl_case('G', 'every stored-value column has its length CHECK with its bound (12 constraints; the task run published value in the place of the progress value)', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF (SELECT count(DISTINCT c.conname) FROM ddl_check_rules() c
            WHERE (
                (c.conname IN ('perennial_task_runs_input_length', 'perennial_task_run_ends_result_length',
                               'perennial_workflow_runs_input_length', 'perennial_workflow_run_signals_payload_length',
                               'perennial_task_run_published_values_shape', 'perennial_workflow_run_steps_static_input_length')
                 AND c.definition LIKE '%<= 267386880)%')
                OR (c.conname IN ('perennial_task_run_ends_error_data_length',
                                  'perennial_task_run_superseded_attempts_error_data_length',
                                  'perennial_workflow_runs_result_or_error_length',
                                  'perennial_workflow_run_steps_envelope_length',
                                  'perennial_caller_commands_payload_length')
                    AND c.definition LIKE '%<= 268435456)%'))) <> 11
           OR (SELECT count(DISTINCT c.conname) FROM ddl_check_rules() c
               WHERE c.conname = 'perennial_cluster_settings_stored_value_limit_range'
                 AND c.definition LIKE '%267386880%') <> 1 THEN
            RAISE check_violation USING CONSTRAINT = 'a34_bounds_missing';
        END IF;
    END $d$$q$);
SELECT ddl_case('G', 'progress value of 268,435,457 bytes (one byte over STORED_VALUE_MAXIMUM) (removed: the progress row)', 'REFUSE undefined_table:perennial_task_run_progress',
    $q$INSERT INTO perennial_task_run_progress VALUES (uuidv7(), 1, now(), 1, 1, convert_to(repeat('a', 268435457), 'SQL_ASCII'))$q$);

------------------------------------------------------------------------------------------------------------------------
-- Part H: the CHECKs of. inserts this file before
-- the summary, and the summary counts it.
-- - the 51 cases of. applies over the kind list of the
-- steps is the list of. Kind 7 (the group wait) is retired, and stop steps is kind 15, so the kind cases of
-- run on the CHECK of and the cases of kind 7 are in.
-- - the 45 cases of.
-- - The attack fixes (cancel_request_shape: state 9 with no ending needs a delivered request),
-- (bounded_start_shape: state 4 needs members_started = member_count), (every signal has its dedup digest;
-- the dedup index has no predicate) and (the plain table perennial_workflow_run_quarantines replaces the partial
-- index perennial_workflow_runs_quarantined); (quarantine reason 12), 47 (the event code CHECK) and 49
-- (the operator command sweep mark); and more cases of.
-- Each case name starts with its amendment or finding id. Every helper names every column of its table. A helper
-- with named parameters is called in named notation; each default gives the plain row.
------------------------------------------------------------------------------------------------------------------------
CREATE TABLE perennial_workflow_run_signals_c3 PARTITION OF perennial_workflow_run_signals FOR VALUES IN (3);
CREATE TABLE perennial_workflow_run_events_c3 PARTITION OF perennial_workflow_run_events FOR VALUES IN (3);

-- A workflow run with the facts as parameters (class 3; a durable function by default). Derived when they are
-- the SQL NULL: p_quarantine_xact, p_schedule, p_build (stage 1,
-- with shape 1, for a graph), p_rank, p_ended_xact (1 for an
-- ended run). A quarantine at the crash limit (reason 4) is on the ISOLATED route (wake_up_placement 2).
-- p_cancel_seq, p_window_end and p_delivered give end_request_event_seq, end_window_ends_at and
-- end_request_received_step_seq.
CREATE FUNCTION ddl_run53_sql(p_state int, p_form int DEFAULT 2, p_intended text DEFAULT 'NULL',
                              p_ending_at text DEFAULT 'NULL', p_policy text DEFAULT 'NULL',
                              p_pause text DEFAULT 'NULL', p_quarantine text DEFAULT 'NULL',
                              p_quarantine_xact text DEFAULT NULL, p_cancel_seq text DEFAULT 'NULL',
                              p_window_end text DEFAULT 'NULL', p_delivered text DEFAULT 'NULL',
                              p_ended_at text DEFAULT 'NULL', p_outcome text DEFAULT 'NULL',
                              p_origin text DEFAULT '1', p_schedule text DEFAULT NULL, p_build text DEFAULT NULL,
                              p_input text DEFAULT $x$'\x00'$x$, p_rank text DEFAULT NULL,
                              p_ended_xact text DEFAULT NULL, p_depth text DEFAULT '0',
                              p_root text DEFAULT 'u', p_parent text DEFAULT 'NULL',
                              p_parent_step text DEFAULT 'NULL', p_key text DEFAULT 'NULL',
                              p_rerun_of text DEFAULT 'NULL', p_rerun_root text DEFAULT 'NULL',
                              p_started_by text DEFAULT 'NULL', p_started_by_step text DEFAULT 'NULL',
                              p_hook_of text DEFAULT 'NULL', p_hook_of_step text DEFAULT 'NULL',
                              p_hook_index text DEFAULT 'NULL', p_due text DEFAULT 'now()',
                              p_started text DEFAULT 'now()', p_deadline text DEFAULT 'NULL',
                              p_limit text DEFAULT 'NULL', p_limit_key text DEFAULT 'NULL',
                              p_trace text DEFAULT 'NULL', p_carrier text DEFAULT 'NULL',
                              p_fired_by text DEFAULT NULL, p_skipped text DEFAULT NULL,
                              p_fire_command text DEFAULT 'NULL', p_cause text DEFAULT NULL) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, fire_command_id, skipped_before, fired_by, state_change_seq, ending_cause, run_trace_id, run_span_id)
    SELECT u, %s, %s, u, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, 1, %s, %s, 0, 0, 1, %s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1, 0, 0, %s, %s, %s, %s, %s, 3, %s, %s, %s, %s, %s, %s, %s, %s, 1, %s, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$f$, p_root, p_parent, p_key, p_limit_key, p_rerun_of, p_rerun_root, p_started_by, p_hook_of, p_trace, p_started, p_due, p_ended_at, p_ending_at, p_deadline, p_window_end, CASE WHEN p_pause <> 'NULL' THEN '11' ELSE 'NULL' END, CASE WHEN p_quarantine <> 'NULL' THEN '17' ELSE 'NULL' END, coalesce(p_quarantine_xact, CASE WHEN p_quarantine <> 'NULL' THEN 'now()' ELSE 'NULL' END), coalesce(p_ended_xact, CASE WHEN p_ended_at <> 'NULL' THEN '1' ELSE 'NULL' END), CASE WHEN p_form = 1 AND coalesce(p_build, '1') = '1' THEN '1' ELSE 'NULL' END, p_parent_step, CASE WHEN p_form = 2 THEN '1' ELSE 'NULL' END, CASE WHEN p_form = 2 THEN '0' ELSE 'NULL' END, p_limit, p_started_by_step, p_hook_of_step, coalesce(p_schedule, CASE WHEN p_origin = '2' THEN '1' ELSE 'NULL' END), p_state, p_pause, p_quarantine, p_intended, p_form, p_depth, CASE WHEN p_quarantine = '4' THEN '2' ELSE '1' END, CASE WHEN p_form = 1 THEN coalesce(p_build, '1') ELSE 'NULL' END, p_origin, p_hook_index, p_policy, p_input, p_outcome, CASE WHEN p_key <> 'NULL' THEN '''k''' ELSE 'NULL' END, CASE WHEN p_quarantine <> 'NULL' THEN '''\x00''' ELSE 'NULL' END, p_carrier, p_fire_command, coalesce(p_skipped, CASE WHEN p_origin = '2' THEN '0' ELSE 'NULL' END), coalesce(p_fired_by, CASE WHEN p_origin = '2' THEN '1' ELSE 'NULL' END), coalesce(p_cause, CASE WHEN p_ending_at = 'NULL' THEN 'NULL' ELSE CASE CASE WHEN p_intended = 'NULL' THEN p_state::text ELSE p_intended END WHEN '9' THEN '10' WHEN '10' THEN '13' ELSE '8' END END))
$$;

-- A step with the columns as parameters (class 3, step_seq 50). Durable by default (segment 1); p_segment 'NULL'
-- gives a graph step, with its three dependency counters, and with its input bound when a task step started. The
-- step is started from state 3 and ended (ended_at and rank 1) from state 4; p_rank 'NULL' leaves out the rank.
-- p_hooks gives hook_target_ids. A case that gives a parameter of a removed column (the bounded start
-- counts, the hook deadline list, now in perennial_hook_targets) names that column in the insert, so the case
-- shows the removal (REFUSE undefined_column). names_end_request is false on kinds 13 and 14 unless p_names_end
-- gives it.
CREATE FUNCTION ddl_step53_sql(p_kind int, p_state int, p_segment text DEFAULT '1', p_task boolean DEFAULT false,
                               p_due text DEFAULT 'NULL', p_signals text DEFAULT 'NULL',
                               p_members text DEFAULT 'NULL', p_remaining text DEFAULT 'NULL',
                               p_bounded_by text DEFAULT 'NULL', p_member_count text DEFAULT 'NULL',
                               p_open_at_most text DEFAULT 'NULL', p_members_started text DEFAULT 'NULL',
                               p_hooks text DEFAULT 'NULL', p_rank text DEFAULT NULL,
                               p_deadlines text DEFAULT NULL, p_names_end text DEFAULT NULL,
                               p_target text DEFAULT 'NULL', p_static text DEFAULT 'NULL',
                               p_counters text DEFAULT NULL, p_ended_at text DEFAULT NULL,
                               p_started_at text DEFAULT NULL) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_steps (workflow_run_id, span_id, wake_up_span_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids%s)
    VALUES (%s)$f$,
    CASE WHEN coalesce(p_bounded_by, 'NULL') <> 'NULL' THEN ', bounded_start_step_seq' ELSE '' END || CASE WHEN coalesce(p_member_count, 'NULL') <> 'NULL' THEN ', member_count' ELSE '' END || CASE WHEN coalesce(p_open_at_most, 'NULL') <> 'NULL' THEN ', open_at_most' ELSE '' END || CASE WHEN coalesce(p_members_started, 'NULL') <> 'NULL' THEN ', members_started' ELSE '' END || CASE WHEN coalesce(p_deadlines, 'NULL') <> 'NULL' THEN ', hook_deadlines' ELSE '' END
        || CASE WHEN p_state = 5 AND NOT (p_kind IN (1, 2, 3) AND p_task) THEN ', outcome_error_code_id, envelope'
                WHEN p_state = 4 AND NOT (p_kind IN (1, 2, 3) AND p_task) AND NOT p_kind IN (15, 17)
                     AND NOT (p_kind = 5 AND p_segment <> 'NULL') THEN ', envelope' ELSE '' END,
    concat_ws(', ',
    'uuidv7()',
    'perennial_mint_span_id()',
    'perennial_mint_span_id()',
    CASE WHEN p_task THEN 'uuidv7()' ELSE 'NULL' END,
    CASE WHEN p_kind = 4 THEN 'uuidv7()' ELSE 'NULL' END,
    CASE WHEN p_segment <> 'NULL' THEN 'uuidv7()' ELSE 'NULL' END,
    p_target,
    CASE WHEN p_due = 'NULL' AND p_kind IN (13, 14) AND (p_signals <> 'NULL' OR p_names_end = 'true')
         THEN 'now() + interval ''1 day''' ELSE p_due END,
    coalesce(p_started_at, CASE WHEN p_state >= 3 THEN 'now()' ELSE 'NULL' END),
    coalesce(p_ended_at, CASE WHEN p_state >= 4 THEN 'now()' ELSE 'NULL' END),
    'NULL', 'NULL', 'NULL', '50',
    coalesce(p_rank, CASE WHEN p_state >= 4 THEN '1' ELSE 'NULL' END),
    CASE WHEN p_segment = 'NULL' AND p_kind IN (1, 2, 3) AND p_state >= 3 THEN '1' ELSE 'NULL' END,
    p_segment, p_remaining,
    CASE WHEN p_segment = 'NULL' THEN coalesce(p_counters, '0') ELSE coalesce(p_counters, 'NULL') END,
    CASE WHEN p_segment = 'NULL' THEN coalesce(p_counters, '0') ELSE coalesce(p_counters, 'NULL') END,
    CASE WHEN p_segment = 'NULL' THEN coalesce(p_counters, '0') ELSE coalesce(p_counters, 'NULL') END,
    p_kind::text, p_state::text, '3', p_static,
    CASE WHEN p_names_end = 'true' THEN CASE WHEN p_signals = 'NULL' THEN 'ARRAY[901]'
                                             ELSE p_signals || '::integer[] || 901' END
         ELSE p_signals END, p_members, p_hooks) || CASE WHEN coalesce(p_bounded_by, 'NULL') <> 'NULL' THEN ', ' || p_bounded_by ELSE '' END || CASE WHEN coalesce(p_member_count, 'NULL') <> 'NULL' THEN ', ' || p_member_count ELSE '' END || CASE WHEN coalesce(p_open_at_most, 'NULL') <> 'NULL' THEN ', ' || p_open_at_most ELSE '' END || CASE WHEN coalesce(p_members_started, 'NULL') <> 'NULL' THEN ', ' || p_members_started ELSE '' END || CASE WHEN coalesce(p_deadlines, 'NULL') <> 'NULL' THEN ', ' || p_deadlines ELSE '' END
        || CASE WHEN p_state = 5 AND NOT (p_kind IN (1, 2, 3) AND p_task) THEN $x$, 19, '\x03'::bytea$x$
                WHEN p_state = 4 AND NOT (p_kind IN (1, 2, 3) AND p_task) AND NOT p_kind IN (15, 17)
                     AND NOT (p_kind = 5 AND p_segment <> 'NULL') THEN $x$, '\x03'::bytea$x$ ELSE '' END)
$$;

-- A task run with the columns as parameters (class 1, invocation 1, route 1). Origins 4, 5 and 6 name their
-- workflow run; origins 1, 2 and 3 name their request digest; origin 7 names its sender run and step
-- unless p_sent_by gives them; p_key, p_limit, p_limit_key and p_carrier give the key, the limit facts and the
-- trace carrier.
CREATE FUNCTION ddl_task_run53_sql(p_origin int, p_step text DEFAULT 'NULL', p_hook_index text DEFAULT 'NULL',
                                   p_schedule text DEFAULT 'NULL', p_input text DEFAULT $x$'\x00'$x$,
                                   p_sent_by text DEFAULT NULL, p_sent_by_step text DEFAULT NULL,
                                   p_key text DEFAULT 'NULL', p_limit text DEFAULT 'NULL',
                                   p_limit_key text DEFAULT 'NULL', p_carrier text DEFAULT 'NULL',
                                   p_owner text DEFAULT NULL, p_fired_by text DEFAULT NULL,
                                   p_skipped text DEFAULT NULL, p_fire_command text DEFAULT 'NULL') RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by)
    VALUES (uuidv7(), %s, %s, %s, %s, %s, NULL, NULL, %s, now(), now(), NULL, 1, 1, 1, %s, %s, %s, %s, 50, 3, 1, %s, %s, 1, %s, %s, %s, %s, %s, %s)$f$, coalesce(p_owner, CASE WHEN p_origin IN (4, 5, 6) THEN 'uuidv7()' ELSE 'NULL' END), coalesce(p_sent_by, CASE WHEN p_origin = 7 THEN 'uuidv7()' ELSE 'NULL' END), p_limit_key, CASE WHEN p_origin <= 3 THEN 'uuidv7()' ELSE 'NULL' END, p_key, CASE WHEN p_carrier <> 'NULL' THEN 'uuidv7()' ELSE 'NULL' END, p_step, coalesce(p_sent_by_step, CASE WHEN p_origin = 7 THEN '9' ELSE 'NULL' END), p_limit, p_schedule, p_origin, p_hook_index, p_input, p_carrier, CASE WHEN p_key <> 'NULL' THEN '''k''' ELSE 'NULL' END, p_fire_command, coalesce(p_skipped, CASE WHEN p_origin = 2 THEN '0' ELSE 'NULL' END), coalesce(p_fired_by, CASE WHEN p_origin = 2 THEN '1' ELSE 'NULL' END))
$$;

-- A signal with its request id and its first answer, class 3. Every signal has its dedup digest: of its
-- dedup key, or of its request id. p_run, p_dedup and p_seq name the run, the digest and the
-- arrival order of a case that needs two signals of one run.
CREATE FUNCTION ddl_signal53_sql(p_request text, p_answer text, p_payload text DEFAULT $x$'\x00'$x$,
                                 p_run text DEFAULT 'uuidv7()', p_dedup text DEFAULT 'uuidv7()',
                                 p_seq text DEFAULT '1') RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, retention_class_id, accept_answer, buffered_count, payload)
    VALUES (%s, %s, %s, md5(%s)::uuid, %s, now(), 1, NULL, 3, %s, CASE WHEN (%s) = 2 THEN 1 ELSE NULL END, %s)$f$, p_run, p_dedup, p_request, p_payload, p_seq, p_answer, p_answer, p_payload)
$$;

-- A workflow run event of the given kind and code (class 3).
CREATE FUNCTION ddl_event53_sql(p_kind int, p_code text) RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES (uuidv7(), 1, now(), NULL, %s, %s, 3, NULL, NULL)$f$, p_kind, p_code)
$$;

-- (12): workflow runs: state 6 retired, no hook choice, the cancel request facts
SELECT ddl_case('H', 'run: state 6 (before-end hook failed) is retired', 'REFUSE perennial_workflow_runs_state_known',
    ddl_run53_sql(11));
SELECT ddl_case('H', 'run: ending (cancelled) with the running-steps policy and no hook choice', 'ACCEPT',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2'));
SELECT ddl_case('H', 'run: ending with no policy', 'REFUSE perennial_workflow_runs_ending_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()'));
SELECT ddl_case('H', 'run: ending with no cause that entered it', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => 'NULL'));
SELECT ddl_case('H', 'run: an ending cause with no ending', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(1, p_cause => '8'));
SELECT ddl_case('H', 'run: the ending cause is a pause cause (1)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => '1'));
SELECT ddl_case('H', 'run: the ending cause is the cause ended (18)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => '18'));
SELECT ddl_case('H', 'run: the ending cause is a run limit refusal (23)', 'ACCEPT',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => '23'));
-- the ending cause names the end of the run: the intended end of a run in ending, the state of an ended run
SELECT ddl_case('H', 'run: a failing run with the cause of an operator fail (9)', 'ACCEPT',
    ddl_run53_sql(4, p_intended => '8', p_ending_at => 'now()', p_policy => '2', p_cause => '9'));
SELECT ddl_case('H', 'run: a failing run with the cause of a run fail (15)', 'ACCEPT',
    ddl_run53_sql(4, p_intended => '8', p_ending_at => 'now()', p_policy => '2', p_cause => '15'));
SELECT ddl_case('H', 'run: an expiring run with the cause of the deadline (13)', 'ACCEPT',
    ddl_run53_sql(4, p_intended => '10', p_ending_at => 'now()', p_policy => '2', p_cause => '13'));
SELECT ddl_case('H', 'run: a completing run with the cause of the return (8)', 'ACCEPT',
    ddl_run53_sql(4, p_intended => '7', p_ending_at => 'now()', p_policy => '2', p_cause => '8', p_outcome => $x$'\x01'$x$));
SELECT ddl_case('H', 'run: a failing run with a cancel cause (10)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '8', p_ending_at => 'now()', p_policy => '2', p_cause => '10'));
SELECT ddl_case('H', 'run: a failing run quarantined while ending with a run cancel cause (16)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(5, p_intended => '8', p_ending_at => 'now()', p_policy => '2', p_quarantine => '4', p_cause => '16'));
SELECT ddl_case('H', 'run: a cancelling run with the cause of the return (8)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => '8'));
SELECT ddl_case('H', 'run: a cancelling run with the cause of the deadline (13)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => '13'));
SELECT ddl_case('H', 'run: an expiring run with a cancel cause (10)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '10', p_ending_at => 'now()', p_policy => '2', p_cause => '10'));
SELECT ddl_case('H', 'run: a completing run with a cancel cause (10)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '7', p_ending_at => 'now()', p_policy => '2', p_cause => '10', p_outcome => $x$'\x01'$x$));
SELECT ddl_case('H', 'run: the ending cause is a quarantine lift by an operator cancel (24)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => '24'));
SELECT ddl_case('H', 'run: the ending cause is a quarantine lift by a run cancel (25)', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(4, p_intended => '9', p_ending_at => 'now()', p_policy => '2', p_cause => '25'));
SELECT ddl_case('H', 'run: an ended cancelled run keeps a cancel cause', 'ACCEPT',
    ddl_run53_sql(9, p_ending_at => 'now()', p_policy => '2', p_ended_at => 'now()', p_cause => '10'));
SELECT ddl_case('H', 'run: an ended failed run with a cancel cause', 'REFUSE perennial_workflow_runs_ending_cause_shape',
    ddl_run53_sql(8, p_ending_at => 'now()', p_policy => '2', p_ended_at => 'now()', p_cause => '10', p_outcome => $x$'\x01'$x$));
SELECT ddl_case('H', 'run: ending with intended completed (no hook choice to skip)', 'ACCEPT',
    ddl_run53_sql(4, p_intended => '7', p_ending_at => 'now()', p_policy => '2', p_outcome => $x$'\x01'$x$));
SELECT ddl_case('H', 'run: quarantined while ending (crash limit)', 'ACCEPT',
    ddl_run53_sql(5, p_intended => '8', p_ending_at => 'now()', p_policy => '2', p_quarantine => '4'));
SELECT ddl_case('H', 'run: a durable run with an end request not received (its event and its window end)', 'ACCEPT',
    ddl_run53_sql(1, p_cancel_seq => '21', p_window_end => $x$now() + interval '1 hour'$x$));
SELECT ddl_case('H', 'run: an end request received by the wait at step 5, with its rank', 'ACCEPT',
    ddl_run53_sql(1, p_cancel_seq => '21', p_window_end => $x$now() + interval '1 hour'$x$, p_delivered => '5'));
SELECT ddl_case('H', 'run: a paused durable run with an end request', 'ACCEPT',
    ddl_run53_sql(2, p_pause => '1', p_cancel_seq => '21', p_window_end => $x$now() + interval '1 hour'$x$));
SELECT ddl_case('H', 'run: a graph run with an end window', 'REFUSE perennial_workflow_runs_end_window_shape',
    ddl_run53_sql(1, p_form => 1, p_cancel_seq => '21', p_window_end => $x$now() + interval '1 hour'$x$));
SELECT ddl_case('H', 'run: the received step of an end request is gone', 'REFUSE undefined_column:end_request_received_step_seq',
    $q$INSERT INTO perennial_workflow_runs (end_request_received_step_seq) VALUES (5)$q$);
SELECT ddl_case('H', 'run: an end window end alone', 'ACCEPT',
    ddl_run53_sql(1, p_window_end => $x$now() + interval '1 hour'$x$));
SELECT ddl_case('H', 'run: an ended run keeps its end request facts (cancelled after its ending)', 'ACCEPT',
    ddl_run53_sql(9, p_ending_at => 'now()', p_policy => '2', p_cancel_seq => '21', p_window_end => 'now()',
                  p_delivered => '5', p_ended_at => 'now()'));

-- (4): inbox: commands 6, 7, 8 retired; command 11 added; ending_hooks dropped. Columns: workflow_run_id, seq,
-- signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy.
SELECT ddl_case('H', 'inbox: command 11 with no policy is retired', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 11, NULL, NULL)$q$);
SELECT ddl_case('H', 'inbox: command 7 (a before-end hook command) is retired', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 10, NULL, NULL)$q$);
SELECT ddl_case('H', 'inbox: a cancel with its running-steps policy only (no hook choice)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 3, NULL, 2)$q$);
SELECT ddl_case('H', 'inbox: a cancel with no policy', 'REFUSE perennial_workflow_run_inbox_policy_by_command',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 3, NULL, NULL)$q$);

-- (15): steps: kinds 10 and 11 retired; kind 12; the hook list of a durable task
-- or child step; every ended step has its rank; the hook stack table is gone
SELECT ddl_case('H', 'step: kind 10 (before-end hook) is retired #2', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(23, 3, p_task => true));
SELECT ddl_case('H', 'step: kind 11 (after-end hook) is retired #2', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(22, 4, p_task => true));
SELECT ddl_case('H', 'step: kind 12 (the cancel request delivery) is retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(21, 4));
SELECT ddl_case('H', 'step: kind 12 in a graph: retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(21, 4, p_segment => 'NULL'));
SELECT ddl_case('H', 'step: kind 12 not ended (started): retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(21, 3));
SELECT ddl_case('H', 'step: a durable queued task step with 1 hook', 'ACCEPT',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11}'$x$));
SELECT ddl_case('H', 'step: a durable inline task step with 2 hooks', 'ACCEPT',
    ddl_step53_sql(2, 3, p_task => true, p_hooks => $x$'{11,12}'$x$));
SELECT ddl_case('H', 'step: a durable child step with 1 hook', 'ACCEPT',
    ddl_step53_sql(4, 3, p_hooks => $x$'{11}'$x$));
SELECT ddl_case('H', 'step: 9 hooks (above HOOKS_PER_SUBJECT_MAXIMUM, 8 here)', 'REFUSE perennial_workflow_run_steps_hooks_shape',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{1,2,3,4,5,6,7,8,9}'$x$));
SELECT ddl_case('H', 'step: an empty hook list (no hook is NULL)', 'REFUSE perennial_workflow_run_steps_hooks_shape',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{}'$x$));
SELECT ddl_case('H', 'step: a hook list with a NULL element', 'REFUSE perennial_workflow_run_steps_hooks_shape',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11,NULL}'$x$));
SELECT ddl_case('H', 'step: a graph task step with a hook list (a node''s hooks are in the shape)', 'REFUSE perennial_workflow_run_steps_hooks_shape',
    ddl_step53_sql(1, 3, p_segment => 'NULL', p_task => true, p_hooks => $x$'{11}'$x$));
SELECT ddl_case('H', 'step: a durable queued task step with a run limit key', 'REFUSE perennial_workflow_run_steps_limit_key_by_kind',
    regexp_replace(replace(ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11}'$x$),
        'hook_target_ids)', 'hook_target_ids, limit_key_digest)'), '\)$', ', uuidv7())'));
SELECT ddl_case('H', 'step: a sleep with hooks', 'REFUSE perennial_workflow_run_steps_hooks_shape',
    ddl_step53_sql(5, 3, p_due => 'now()', p_hooks => $x$'{11}'$x$));
SELECT ddl_case('H', 'step: an ended step (a sleep) without its rank', 'REFUSE perennial_workflow_run_steps_ended_by_state',
    ddl_step53_sql(5, 4, p_due => 'now()', p_rank => 'NULL'));
SELECT ddl_case('H', 'the hook stack table is gone', 'REFUSE undefined_table:perennial_workflow_run_hook_stack',
    $q$INSERT INTO perennial_workflow_run_hook_stack VALUES (uuidv7(), NULL, 1, 1, 1, 3)$q$);

-- (8): task runs: origin 5 a step hook (with its step), origin 6 a run hook (no step); hook_index for both
SELECT ddl_case('H', 'task run: a step hook (origin 5) with its step and hook index', 'ACCEPT',
    ddl_task_run53_sql(5, p_step => '3', p_hook_index => '1'));
SELECT ddl_case('H', 'task run: a step hook with no step', 'REFUSE perennial_task_runs_step_by_origin',
    ddl_task_run53_sql(5, p_hook_index => '1'));
SELECT ddl_case('H', 'task run: a run hook (origin 6) with a step', 'REFUSE perennial_task_runs_step_by_origin',
    ddl_task_run53_sql(6, p_step => '3', p_hook_index => '1'));
SELECT ddl_case('H', 'task run: a run hook with no step and its hook index', 'ACCEPT',
    ddl_task_run53_sql(6, p_hook_index => '2'));
SELECT ddl_case('H', 'task run: a run hook with no hook index', 'REFUSE perennial_task_runs_hook_index_by_origin',
    ddl_task_run53_sql(6));
SELECT ddl_case('H', 'task run: hook index 9 (above HOOKS_PER_SUBJECT_MAXIMUM, 8 here)', 'REFUSE perennial_task_runs_hook_index_by_origin',
    ddl_task_run53_sql(5, p_step => '3', p_hook_index => '9'));
SELECT ddl_case('H', 'task run: a step task run (origin 4) with a hook index', 'REFUSE perennial_task_runs_hook_index_by_origin',
    ddl_task_run53_sql(4, p_step => '3', p_hook_index => '1'));
SELECT ddl_case('H', 'task run: a plain send (origin 1), unchanged', 'ACCEPT',
    ddl_task_run53_sql(1));

-- (5): queue entries: a task run cancel (cause 3) stops origins 1, 2, 3, 5, 6; causes 4 and 6 stop steps only.
-- ddl_stop_entry_sql(kind, state, cause, stop time, origin)
SELECT ddl_case('H', 'entry: a task run cancel stops a step hook (cause 3, origin 5)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 5));
SELECT ddl_case('H', 'entry: a task run cancel stops a run hook (cause 3, origin 6)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 6));
SELECT ddl_case('H', 'entry: a task run cancel of a step stays refused (cause 3, origin 4)', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 4));
SELECT ddl_case('H', 'entry: a run''s ending never stops a hook (cause 4, origin 6)', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '4', 'now()', 6));
SELECT ddl_case('H', 'entry: the code''s stop of a step (cause 6, origin 4)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '6', 'now()', 4));

-- (3): the run hooks of a workflow version. Columns: workflow_version_id, workflow_id, wake_up_queue_id,
-- wake_up_priority, version, execution_mode, run_limit_policy, max_open, hook_task_name_ids, hook_deadlines.
SELECT ddl_case('H', 'version: 2 run hook targets, in hook index order', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (201, 2, NULL, NULL, 1, 50, 1, 1, NULL, 2, '{11,12}', NULL, perennial_now(), 3)$q$);
SELECT ddl_case('H', 'version: no run hook', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (202, 2, NULL, NULL, 1, 50, 2, 1, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('H', 'version: 9 run hook targets', 'REFUSE perennial_workflow_versions_hooks_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (203, 2, NULL, NULL, 1, 50, 3, 1, NULL, 2, '{1,2,3,4,5,6,7,8,9}', NULL, perennial_now(), 3)$q$);
-- the signals that a version accepts: NULL (none) or 1 to 1,001 ids, one dimension from 1, no NULL element
SELECT ddl_case('H', 'version: two accepted signals', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (206, 2, NULL, NULL, 1, 50, 6, 1, NULL, 2, NULL, '{3,7}', perennial_now(), 3)$q$);
SELECT ddl_case('H', 'version: an empty signal list (no signal is NULL)', 'REFUSE perennial_workflow_versions_signals_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (207, 2, NULL, NULL, 1, 50, 7, 1, NULL, 2, NULL, '{}', perennial_now(), 3)$q$);
SELECT ddl_case('H', 'version: a signal list with a NULL element', 'REFUSE perennial_workflow_versions_signals_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (208, 2, NULL, NULL, 1, 50, 8, 1, NULL, 2, NULL, '{3,NULL}', perennial_now(), 3)$q$);
SELECT ddl_case('H', 'version: 1,002 accepted signals', 'REFUSE perennial_workflow_versions_signals_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (209, 2, NULL, NULL, 1, 50, 9, 1, NULL, 2, NULL,
    (SELECT array_agg(g) FROM generate_series(1, 1002) AS g), perennial_now(), 3)$q$);
SELECT ddl_case('H', 'version: a signal list of two dimensions', 'REFUSE perennial_workflow_versions_signals_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (210, 2, NULL, NULL, 1, 50, 10, 1, NULL, 2, NULL, '{{3},{7}}', perennial_now(), 3)$q$);
-- (7): the written deadline of each hook is stored with its list, element by element
SELECT ddl_case('H', 'step: a hook target list', 'ACCEPT',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11}'$x$, p_deadlines => 'NULL'));
SELECT ddl_case('H', 'step: a deadline list with no hook list: the column is removed', 'REFUSE undefined_column:hook_deadlines',
    ddl_step53_sql(1, 3, p_task => true, p_deadlines => $x$'{1 hour}'$x$));
SELECT ddl_case('H', 'step: two hooks and one deadline: the deadline list is removed', 'REFUSE undefined_column:hook_deadlines',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11,12}'$x$, p_deadlines => $x$'{1 hour}'$x$));
SELECT ddl_case('H', 'step: a hook deadline list (zero): the column is removed', 'REFUSE undefined_column:hook_deadlines',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11}'$x$, p_deadlines => $x$'{0 seconds}'$x$));
SELECT ddl_case('H', 'step: a NULL element for HookDeadline.NONE: the deadline list is removed', 'REFUSE undefined_column:hook_deadlines',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11,12}'$x$, p_deadlines => $x$'{NULL, 1 hour}'$x$));
SELECT ddl_case('H', 'version: run hook targets with no deadline list', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (204, 2, NULL, NULL, 1, 50, 4, 1, NULL, 2, '{11}', NULL, perennial_now(), 3)$q$);
SELECT ddl_case('H', 'version: the run hook deadline list is removed', 'REFUSE undefined_column:hook_deadlines',
    $q$INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
    wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids, hook_deadlines, registered_at, retention_class_id)
    VALUES (205, 2, NULL, 1, 50, 5, 1, NULL, '{11}', '{-1 second}', perennial_now(), 3)$q$);

-- (4): operator commands: kinds 6, 7, 8 retired; kind 11 (cancel request) with answer 1 or 4. Columns:
-- command_id, subject_id, applied_at, kind, answer, answer_detail, operator_reason.
SELECT ddl_case('H', 'operator command: an end request (kind 11), recorded (answer 1)', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 11, 1, NULL, 'customer left')$q$);
SELECT ddl_case('H', 'operator command: answer 4 (window shortened) is retired with the window shortening', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 11, 4, NULL, 'sooner')$q$);
SELECT ddl_case('H', 'operator command: kind 6 (a before-end hook command) is retired', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 23, 1, NULL, 'retry the hook')$q$);
SELECT ddl_case('H', 'operator command: an end request answered stop requested (2)', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 11, 2, NULL, 'customer left')$q$);

-- (20): steps: kinds 13 wait for first, 14 wait for all, 15 stop steps, 16 bounded start (durable only); kind 7
-- retired; kind 6 graph only; the member list
SELECT ddl_case('H', 'step: a wait for first with work members', 'ACCEPT',
    ddl_step53_sql(13, 3, p_members => $x$'{3,4,5}'$x$));
SELECT ddl_case('H', 'step: a wait for first with signals only', 'ACCEPT',
    ddl_step53_sql(13, 3, p_signals => $x$'{7}'$x$));
SELECT ddl_case('H', 'step: a wait for first with members, signals and a time', 'ACCEPT',
    ddl_step53_sql(13, 3, p_members => $x$'{3}'$x$, p_signals => $x$'{7}'$x$, p_due => 'now()'));
SELECT ddl_case('H', 'step: a wait for first with no member', 'REFUSE perennial_workflow_run_steps_wait_shape',
    ddl_step53_sql(13, 3));
SELECT ddl_case('H', 'step: a wait for all with members and remaining_members', 'ACCEPT',
    ddl_step53_sql(14, 3, p_members => $x$'{3,4}'$x$, p_remaining => '2'));
SELECT ddl_case('H', 'step: a wait for all with a signal arrival: an early member', 'ACCEPT',
    ddl_step53_sql(14, 3, p_members => $x$'{3,4}'$x$, p_remaining => '2', p_signals => $x$'{7}'$x$));
SELECT ddl_case('H', 'step: a wait for all with remaining_members above its member count', 'REFUSE perennial_workflow_run_steps_wait_shape',
    ddl_step53_sql(14, 3, p_members => $x$'{3,4}'$x$, p_remaining => '3'));
SELECT ddl_case('H', 'step: stop steps (kind 15)', 'ACCEPT',
    ddl_step53_sql(15, 3, p_members => $x$'{3}'$x$, p_remaining => '1'));
SELECT ddl_case('H', 'step: stop steps with a time', 'REFUSE perennial_workflow_run_steps_due_by_kind',
    ddl_step53_sql(15, 3, p_members => $x$'{3}'$x$, p_remaining => '1', p_due => 'now()'));
SELECT ddl_case('H', 'step: kind 7 (the group wait) is retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(24, 3));
SELECT ddl_case('H', 'step: kind 6 (signal wait) in a durable function', 'REFUSE perennial_workflow_run_steps_signal_wait_graph_only',
    ddl_step53_sql(6, 3, p_signals => $x$'{7}'$x$));
SELECT ddl_case('H', 'step: kind 6 (signal wait) in a graph', 'ACCEPT',
    ddl_step53_sql(6, 3, p_segment => 'NULL', p_signals => $x$'{7}'$x$));
SELECT ddl_case('H', 'step: a wait for first in a graph', 'REFUSE perennial_workflow_run_steps_durable_wait_kinds',
    ddl_step53_sql(13, 3, p_segment => 'NULL', p_members => $x$'{3}'$x$));
SELECT ddl_case('H', 'step: the bounded start is removed: no column member_count', 'REFUSE undefined_column:member_count',
    ddl_step53_sql(20, 3, p_member_count => '10', p_open_at_most => '3', p_members_started => '3'));
SELECT ddl_case('H', 'step: a bounded start with open_at_most above member_count: removed', 'REFUSE undefined_column:member_count',
    ddl_step53_sql(20, 3, p_member_count => '10', p_open_at_most => '11', p_members_started => '3'));
SELECT ddl_case('H', 'step: kind 16 (the bounded start) is retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(20, 3));
SELECT ddl_case('H', 'step: a member of a bounded start: removed: no column bounded_start_step_seq', 'REFUSE undefined_column:bounded_start_step_seq',
    ddl_step53_sql(1, 3, p_task => true, p_bounded_by => '40'));
SELECT ddl_case('H', 'step: a sleep as a member of a bounded start: removed', 'REFUSE undefined_column:bounded_start_step_seq',
    ddl_step53_sql(5, 3, p_due => 'now()', p_bounded_by => '40'));
SELECT ddl_case('H', 'step: a member list with a NULL', 'REFUSE perennial_workflow_run_steps_wait_members_list',
    ddl_step53_sql(13, 3, p_members => $x$'{3,NULL}'$x$));
SELECT ddl_case('H', 'step: a member list of 10,001 members (above WAIT_MEMBER_MAXIMUM, 10,000 here)', 'REFUSE perennial_workflow_run_steps_wait_members_list',
    ddl_step53_sql(13, 3, p_members => '(SELECT array_agg(g) FROM generate_series(1, 10001) g)'));

-- (4): open waits of kinds 13, 14, 15; kind 15 has no time. Columns: workflow_run_id, due_at, step_seq, kind.
SELECT ddl_case('H', 'open wait: a wait for first (13) with a time', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_open_waits VALUES (uuidv7(), now(), 9, 13)$q$);
SELECT ddl_case('H', 'open wait: a wait for all (14) with no time', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_open_waits VALUES (uuidv7(), NULL, 9, 14)$q$);
SELECT ddl_case('H', 'open wait: stop steps (15) with a time', 'REFUSE perennial_workflow_run_open_waits_due_by_kind',
    $q$INSERT INTO perennial_workflow_run_open_waits VALUES (uuidv7(), now(), 9, 15)$q$);
SELECT ddl_case('H', 'open wait: kind 7 (the group wait) is retired', 'REFUSE perennial_workflow_run_open_waits_kind_known',
    $q$INSERT INTO perennial_workflow_run_open_waits VALUES (uuidv7(), NULL, 9, 7)$q$);

-- (2): the quarantine time of the current quarantine
SELECT ddl_case('H', 'run: quarantined with its quarantine time (quarantined_at)', 'ACCEPT',
    ddl_run53_sql(3, p_quarantine => '2'));
SELECT ddl_case('H', 'run: quarantined without its quarantine time', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run53_sql(3, p_quarantine => '2', p_quarantine_xact => 'NULL'));

-- (6): one request record window and the cluster cap; the request id and first answer of a signal.
-- Cluster settings columns: registered_at, stored_value_limit, registered_by, cluster_cap, worker_snapshot_days,
-- incident_record_days, request_record_days. The row of part G goes first (one row at most).
DELETE FROM perennial_cluster_settings;
SELECT ddl_case('H', 'cluster settings: one request record window and a cluster cap of 50', 'ACCEPT',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 1, 50, 7, 30, 7, 30, gen_random_uuid())$q$);
SELECT ddl_case('H', 'cluster settings: a cluster cap of 0', 'REFUSE perennial_cluster_settings_cluster_cap_range',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 1, 0, 7, 30, 7, 30, gen_random_uuid())$q$);
SELECT ddl_case('H', 'cluster settings: a request record window of 0 days #2', 'REFUSE perennial_cluster_settings_windows_range',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 1, NULL, 7, 30, 0, 30, gen_random_uuid())$q$);
SELECT ddl_case('H', 'signal: with its request id and its first answer (1 delivered)', 'ACCEPT',
    ddl_signal53_sql('uuidv7()', '1'));
SELECT ddl_case('H', 'signal: with no request id', 'REFUSE not_null:request_id',
    ddl_signal53_sql('NULL', '1'));
SELECT ddl_case('H', 'signal: an unknown first answer (3)', 'REFUSE perennial_workflow_run_signals_accept_answer_known',
    ddl_signal53_sql('uuidv7()', '3'));

-- (5): the schedule of a fire, exactly with origin 2, on workflow runs and task runs
SELECT ddl_case('H', 'run: a schedule fire (origin 2) with its schedule', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '2'));
SELECT ddl_case('H', 'run: a schedule fire with no schedule', 'REFUSE perennial_workflow_runs_schedule_by_origin',
    ddl_run53_sql(1, p_origin => '2', p_schedule => 'NULL'));
SELECT ddl_case('H', 'task run: a schedule fire (origin 2) with its schedule', 'ACCEPT',
    ddl_task_run53_sql(2, p_schedule => '5'));
SELECT ddl_case('H', 'task run: a schedule fire with no schedule', 'REFUSE perennial_task_runs_schedule_by_origin',
    ddl_task_run53_sql(2));
SELECT ddl_case('H', 'task run: a send (origin 1) with a schedule', 'REFUSE perennial_task_runs_schedule_by_origin',
    ddl_task_run53_sql(1, p_schedule => '5'));

-- (2): one row per incident. Columns: incident_id, xact_id, at, worker_id, exit_value, execution_mode,
-- exit_kind, suspect_count, suspects.
INSERT INTO perennial_child_process_incidents VALUES (31, now(), 1, 9, 2, 1, 2, '\x01');
SELECT ddl_case('H', 'incident: a second row of one incident', 'REFUSE perennial_child_process_incidents_pkey',
    $q$INSERT INTO perennial_child_process_incidents VALUES (31, now(), 1, 9, 2, 1, 3, '\x01')$q$);
SELECT ddl_case('H', 'incident: one seat occupant (a certain culprit, never an incident)', 'REFUSE perennial_child_process_incidents_suspect_bounds',
    $q$INSERT INTO perennial_child_process_incidents VALUES (32, now(), 1, 9, 2, 1, 1, '\x01')$q$);
DELETE FROM perennial_child_process_incidents;

-- pause reason 2 and on_error retired
SELECT ddl_case('H', 'run: pause reason 2 (pause after a node failure) is retired', 'REFUSE perennial_workflow_runs_pause_by_state',
    ddl_run53_sql(2, p_pause => '4'));
SELECT ddl_case('H', 'run: an operator pause (reason 1)', 'ACCEPT',
    ddl_run53_sql(2, p_pause => '1'));
SELECT ddl_case('H', 'run: a built graph with no on_error', 'ACCEPT',
    ddl_run53_sql(1, p_form => 1));
SELECT ddl_case('H', 'run: a graph that awaits its build', 'ACCEPT',
    ddl_run53_sql(1, p_form => 1, p_build => '2'));

-- a key window of zero. Columns: key_digest, subject_id, request_digest,
-- expires_at, reserve_for, subject_kind, state, window_kind.
SELECT ddl_case('H', 'key: a window of 0', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '0', 1, 1, NULL)$q$);
SELECT ddl_case('H', 'key: a window of 31 days (30-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '31 days', 1, 1, NULL)$q$);

-- (3): a run that ended cancelled with no ending had its request delivered (CancelRequestAcceptedByCode)
SELECT ddl_case('H', 'run: ended cancelled with no ending and no end request', 'REFUSE perennial_workflow_runs_end_window_shape',
    ddl_run53_sql(9, p_ended_at => 'now()'));
SELECT ddl_case('H', 'run: ended cancelled with no ending, its end request received', 'ACCEPT',
    ddl_run53_sql(9, p_cancel_seq => '21', p_window_end => 'now()', p_delivered => '5', p_ended_at => 'now()'));
SELECT ddl_case('H', 'run: ended cancelled after an ending (its time and policy), no request', 'ACCEPT',
    ddl_run53_sql(9, p_ending_at => 'now()', p_policy => '2', p_ended_at => 'now()'));

-- (3): a bounded start ends (state 4) only when its start pointer passed every member
SELECT ddl_case('H', 'step: the start pointer is removed with the bounded start', 'REFUSE undefined_column:member_count',
    ddl_step53_sql(20, 4, p_member_count => '10', p_open_at_most => '3', p_members_started => '7'));
SELECT ddl_case('H', 'step: a bounded start ended with members_started = member_count: removed', 'REFUSE undefined_column:member_count',
    ddl_step53_sql(20, 4, p_member_count => '10', p_open_at_most => '3', p_members_started => '10'));
SELECT ddl_case('H', 'step: a bounded start cancelled (state 7): removed', 'REFUSE undefined_column:member_count',
    ddl_step53_sql(20, 7, p_member_count => '10', p_open_at_most => '3', p_members_started => '7'));

-- (9): the code of a state change (kind 1) is a cause; of a quarantine (kind 2), a reason; other kinds are free
SELECT ddl_case('H', 'event: a state change with cause 24 (quarantine lifted by an operator cancel)', 'ACCEPT',
    ddl_event53_sql(1, '24'));
SELECT ddl_case('H', 'event: a state change with cause 25 (quarantine lifted by a run cancel)', 'ACCEPT',
    ddl_event53_sql(1, '25'));
SELECT ddl_case('H', 'event: a state change with cause 12 (ending by the pause expiry, retired with )', 'REFUSE perennial_workflow_run_events_code_by_kind',
    ddl_event53_sql(1, '26'));
SELECT ddl_case('H', 'event: a state change with cause 14 (a before-end hook cause, retired)', 'REFUSE perennial_workflow_run_events_code_by_kind',
    ddl_event53_sql(1, '27'));
SELECT ddl_case('H', 'event: a state change with cause 19 (ending by the end window)', 'ACCEPT',
    ddl_event53_sql(1, '19'));
SELECT ddl_case('H', 'event: a state change with cause 20 (ending by the code after an end request)', 'ACCEPT',
    ddl_event53_sql(1, '20'));
SELECT ddl_case('H', 'event: a state change with no cause', 'REFUSE perennial_workflow_run_events_code_by_kind',
    ddl_event53_sql(1, 'NULL'));
SELECT ddl_case('H', 'event: a quarantine (kind 2) with reason 12', 'ACCEPT',
    ddl_event53_sql(2, '12'));
SELECT ddl_case('H', 'event: a quarantine with reason 13 (END_HOOK_TARGET_NOT_IN_CALLABLE_DEFINITIONS; 16 is unknown, part J)', 'ACCEPT',
    ddl_event53_sql(2, '13'));
SELECT ddl_case('H', 'event: a step change (kind 3) with no code', 'ACCEPT',
    ddl_event53_sql(3, 'NULL'));

-- (2): quarantine reason 12 (DURABLE_SUSPEND_SWALLOWED) in state 3 only
SELECT ddl_case('H', 'run: quarantined, reason 12 (DURABLE_SUSPEND_SWALLOWED)', 'ACCEPT',
    ddl_run53_sql(3, p_quarantine => '12'));
SELECT ddl_case('H', 'run: quarantined while ending, reason 12 (state 3 only)', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run53_sql(5, p_quarantine => '12', p_intended => '8', p_ending_at => 'now()', p_policy => '2'));

-- (1): the one row of the operator command sweep mark
-- the operator command sweep mark is row 2 of perennial_sweep_marks
INSERT INTO perennial_sweep_marks VALUES ('-infinity', 2);
SELECT ddl_case('H', 'operator command sweep mark: a second row (removed: the two sweep mark tables)', 'REFUSE undefined_table:perennial_operator_command_sweep_mark',
    $q$INSERT INTO perennial_operator_command_sweep_mark VALUES (now())$q$);

-- More cases of (8)
SELECT ddl_case('H', 'signal: a dedup key needs its request id too', 'REFUSE not_null:request_id',
    ddl_signal53_sql('NULL', '2'));
SELECT ddl_case('H', 'inbox: command 11 with a policy (it carries none)', 'REFUSE perennial_workflow_run_inbox_policy_by_command',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 11, NULL, 2)$q$);
SELECT ddl_case('H', 'inbox: command 11 without a policy is retired', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 4, NULL, 11, NULL, NULL)$q$);
SELECT ddl_case('H', 'entry: a step hook (origin 5) stopped by its workflow''s code (cause 6)', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '6', 'now()', 5));
SELECT ddl_case('H', 'entry: a step hook stopped by its run''s ending (cause 4)', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '4', 'now()', 5));
SELECT ddl_case('H', 'entry: a step hook stopped by a task run cancel (cause 3)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 5));
INSERT INTO perennial_schedule_names VALUES (1, 'nightly-report');
SELECT ddl_case('H', 'schedule name: a name registered twice (id 1002: ids 2 to 13 are seed rows)', 'REFUSE perennial_schedule_names_name', $q$INSERT INTO perennial_schedule_names VALUES (1002, 'nightly-report')$q$);
SELECT ddl_case('H', 'step: a kind 12 step in a graph (segment NULL): retired', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(21, 4, p_segment => 'NULL'));

-- (2): every signal has its dedup digest, and the dedup index covers every signal
SELECT ddl_case('H', 'signal: with no dedup digest', 'REFUSE not_null:dedup_digest',
    ddl_signal53_sql('uuidv7()', '1', p_dedup => 'NULL'));
INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, retention_class_id, accept_answer, payload)
    VALUES ('00000000-0000-7000-8000-0000000052a1', '00000000-0000-7000-8000-0000000052d1', uuidv7(), md5('\x00')::uuid, 1, now(), 1, NULL, 3, 1, '\x00');
SELECT ddl_case('H', 'signal: a second signal of one run with the same dedup digest', 'REFUSE perennial_workflow_run_signals_dedup',
    ddl_signal53_sql('uuidv7()', '2', p_run => $x$'00000000-0000-7000-8000-0000000052a1'$x$,
                     p_dedup => $x$'00000000-0000-7000-8000-0000000052d1'$x$, p_seq => '2'));

-- (3): the lookup of the quarantined run list, one row per current quarantine. Columns: workflow_run_id,
-- quarantined_at, quarantine_event_seq, workflow_version_id, quarantine_reason, retention_class_id.
SELECT ddl_case('H', 'quarantine row: reason 12', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES ('00000000-0000-7000-8000-0000000051a1', '2026-01-01 00:00:41+00', 17, 1, 12, 3)$q$);
SELECT ddl_case('H', 'quarantine row: reason 13 (END_HOOK_TARGET_NOT_IN_CALLABLE_DEFINITIONS; 16 is unknown, part J)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:42+00', 18, 1, 13, 3)$q$);
SELECT ddl_case('H', 'quarantine row: the same key twice', 'REFUSE perennial_workflow_run_quarantines_pkey',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES ('00000000-0000-7000-8000-0000000051a1', '2026-01-01 00:00:41+00', 19, 1, 12, 3)$q$);

------------------------------------------------------------------------------------------------------------------------
-- Part I: the CHECKs of. inserts this file before
-- the summary, and the summary counts it.
-- - the CHECKs of appendix A (run limits, the end request, the recorded calls
-- to other runs, hook targets, workflow run origins and the due time, caller command kinds), with the step kinds
-- of the recorded calls renumbered 18 to 21.
-- - the CHECKs of (the not-completed list columns, trace facts, the
-- progress save count, schedule pauses and fire records, the drain request of a worker, operator commands on
-- subjects with an integer id, the join node, exclusive leases, the end position of a workflow run), with operator
-- command kinds 13 to 16 and fire refusal causes 1 to 4.
-- - The attack fixes of (the limit facts on every queue entry), (caller command
-- kinds 6 and 7), (schedule state resumed_at), (the exclusive lease table), (the drain request
-- columns); the retired event kinds 9 and 10 and event kind 11.
-- Each case name starts with its amendment or finding id. A refused case has one fault, so the named constraint is the
-- first failing CHECK (PostgreSQL tests CHECKs in name order).
------------------------------------------------------------------------------------------------------------------------

-- A queue entry with the facts as parameters. An attempt (kind 1) is a plain send (origin 1) unless p_origin or
-- p_owner says else; a wake-up (kind 2) names no attempt fact. p_limit and p_limit_key give the limit facts.
CREATE FUNCTION ddl_entry54_sql(p_kind int, p_state int, p_limit text DEFAULT 'NULL', p_limit_key text DEFAULT 'NULL',
                                p_wait_seq text DEFAULT 'NULL', p_parked text DEFAULT 'NULL',
                                p_deadline text DEFAULT 'NULL', p_origin text DEFAULT NULL,
                                p_owner text DEFAULT 'NULL', p_worker text DEFAULT 'NULL',
                                p_stripe text DEFAULT 'NULL', p_claims text DEFAULT NULL) RETURNS text
LANGUAGE sql AS $$
SELECT CASE WHEN p_kind = 1 THEN format($f$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe, step_seq)
    VALUES (uuidv7(), %s, %s, now(), NULL, NULL, %s, NULL, %s, NULL, NULL, %s, 1, %s, %s, %s, 50, %s, %s, %s, %s, %s, NULL, 1, %s, NULL, %s)$f$, p_owner, p_limit_key, p_parked, p_wait_seq, p_deadline, p_worker, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, p_limit, p_state, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END, coalesce(p_claims, CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END), coalesce(p_origin, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END, p_stripe, CASE WHEN p_origin = '4' THEN '1' ELSE 'NULL' END)
    ELSE (SELECT format($f$INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, claimed_at, parked_at, claim_generation, limit_wait_seq, deadline, route_id, worker_id, run_limit_id, priority, state, retention_class_id, queue_stripe, cluster_stripe%s)
    VALUES (uuidv7(), %s, now(), NULL, %s, NULL, %s, %s, 1, %s, %s, 50, %s, 1, %s, NULL%s)$f$, (z.x)[1], p_limit_key, p_parked, p_wait_seq, p_deadline, p_worker, p_limit, p_state, p_stripe, (z.x)[2])
     FROM (SELECT ddl_wake_extra(ARRAY['owner_workflow_run_id', 'lease_until', 'begun_at', 'stop_requested_at', 'task_name_id', 'attempt', 'claims', 'origin', 'suspect_count', 'stop_cause']::text[], ARRAY[format('%s', p_owner), format('NULL'), format('NULL'), format('NULL'), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END), format('%s', coalesce(p_claims, CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END)), format('%s', coalesce(p_origin, CASE WHEN p_kind = 1 THEN '1' ELSE 'NULL' END)), format('%s', CASE WHEN p_kind = 1 THEN '0' ELSE 'NULL' END), format('NULL')]::text[]) AS x) z) END
$$;

-- (52): run limits by key
SELECT ddl_case('I', 'run limit: 5 places, no reuse delay', 'ACCEPT',
    $q$INSERT INTO perennial_run_limits VALUES (1, 5, NULL, 1, 'vendor-x', NULL, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: 0 places', 'REFUSE perennial_run_limits_max_open_range',
    $q$INSERT INTO perennial_run_limits VALUES (2, 0, NULL, 1, 'zero', NULL, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: 10,001 places (RUN_LIMIT_MAXIMUM 10,000 here)', 'REFUSE perennial_run_limits_max_open_range',
    $q$INSERT INTO perennial_run_limits VALUES (3, 10001, NULL, 1, 'too-many', NULL, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: 10,000 places', 'ACCEPT',
    $q$INSERT INTO perennial_run_limits VALUES (4, 10000, NULL, 1, 'many', NULL, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: a reuse delay of 0', 'REFUSE perennial_run_limits_reuse_range',
    $q$INSERT INTO perennial_run_limits VALUES (5, 5, interval '0', 1, 'reuse-zero', NULL, 1, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: a reuse delay of 1 day', 'ACCEPT',
    $q$INSERT INTO perennial_run_limits VALUES (6, 5, interval '1 day', 1, 'rate', NULL, 1, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: a reuse delay that counts from the end of the holder', 'ACCEPT',
    $q$INSERT INTO perennial_run_limits VALUES (10, 5, interval '1 day', 1, 'gap', NULL, 1, 1, 2)$q$);
SELECT ddl_case('I', 'run limit: a reuse delay with no start', 'REFUSE perennial_run_limits_reuse_from_matches_reuse',
    $q$INSERT INTO perennial_run_limits VALUES (11, 5, interval '1 day', 1, 'no-start', NULL, 1, 1, NULL)$q$);
SELECT ddl_case('I', 'run limit: a start with no reuse delay', 'REFUSE perennial_run_limits_reuse_from_matches_reuse',
    $q$INSERT INTO perennial_run_limits VALUES (11, 5, NULL, 1, 'no-delay', NULL, 1, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: an unknown start of the reuse delay', 'REFUSE perennial_run_limits_reuse_from_matches_reuse',
    $q$INSERT INTO perennial_run_limits VALUES (11, 5, interval '1 day', 1, 'start-three', NULL, 1, 1, 3)$q$);
SELECT ddl_case('I', 'run limit: a reuse delay of 1 day and 1 microsecond (1-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_run_limits VALUES (7, 5, interval '1 day 0.000001 seconds', 1, 'rate-over', NULL, 1, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: an empty name', 'REFUSE perennial_run_limits_name_length',
    $q$INSERT INTO perennial_run_limits VALUES (8, 5, NULL, 1, '', NULL, 1, 1)$q$);
SELECT ddl_case('I', 'run limit: a second limit with the same name', 'REFUSE perennial_run_limits_name_key',
    $q$INSERT INTO perennial_run_limits VALUES (9, 5, NULL, 1, 'vendor-x', NULL, 1, 1)$q$);
SELECT ddl_case('I', 'task name: a queued task that names a limit per input field', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (701, 1, 7, 9301, 1, 1, 2, 2, 'limited.task', 1)$q$);
SELECT ddl_case('I', 'task name: a limit with no scope', 'REFUSE perennial_task_names_run_limit_shape',
    $q$INSERT INTO perennial_task_names VALUES (702, 1, 7, 1, 1, 1, 2, NULL, 'limited.noscope', 1)$q$);
SELECT ddl_case('I', 'task name: a scope with no limit', 'REFUSE perennial_task_names_run_limit_shape',
    $q$INSERT INTO perennial_task_names VALUES (703, 1, 7, NULL, 1, 1, 2, 1, 'limited.nolimit', 1)$q$);
SELECT ddl_case('I', 'task name: scope 3 is the creating run', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (704, 1, 7, 9302, 1, 1, 2, 3, 'limited.scope3', 1)$q$);
SELECT ddl_case('I', 'task name: a database step task that names a limit', 'REFUSE perennial_task_names_run_limit_shape',
    $q$INSERT INTO perennial_task_names VALUES (705, 1, 7, 1, NULL, 2, NULL, 1, 'limited.dbstep', NULL)$q$);
SELECT ddl_case('I', 'version: a workflow that names a limit for the whole limit', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (301, 3, NULL, 1, 1, 50, 1, 1, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('I', 'version: a scope with no limit', 'REFUSE perennial_workflow_versions_run_limit_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (302, 3, NULL, NULL, 1, 50, 2, 1, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('I', 'version: scope 3 is the creating run', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (303, 3, NULL, 9302, 1, 50, 3, 1, 3, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('I', 'version: the refuse-only workflow run limit is removed: no column run_limit_policy', 'REFUSE undefined_column:run_limit_policy',
    $q$INSERT INTO perennial_workflow_versions (run_limit_policy, retention_class_id) VALUES (2, 3)$q$);
SELECT ddl_case('I', 'version: no column max_open (the count is in perennial_run_limits)', 'REFUSE undefined_column:max_open',
    $q$INSERT INTO perennial_workflow_versions (max_open, retention_class_id) VALUES (5, 3)$q$);
SELECT ddl_case('I', 'run: no column scope_digest (the limit key is limit_key_digest)', 'REFUSE undefined_column:scope_digest',
    $q$INSERT INTO perennial_workflow_runs (scope_digest) VALUES (uuidv7())$q$);
SELECT ddl_case('I', 'the workflow run limit places table is removed', 'REFUSE undefined_table:perennial_workflow_run_limit_places',
    $q$INSERT INTO perennial_workflow_run_limit_places VALUES (1, uuidv7(), uuidv7(), now(), 1)$q$);
SELECT ddl_case('I', 'limit key: one place, held, no waiter', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_keys VALUES ('00000000-0000-7000-8000-0000000a0001', NULL, 1, 1, 1, 0)$q$);
SELECT ddl_case('I', 'limit key: full (5 of 5 held) with 3 waiters', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), NULL, 1, 5, 5, 3)$q$);
SELECT ddl_case('I', 'limit key: a waiter while a place has no holder', 'REFUSE perennial_run_limit_keys_counts',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), NULL, 1, 2, 1, 1)$q$);
SELECT ddl_case('I', 'limit key: idle (no holder, no waiter) with its idle time', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), now(), 6, 2, 0, 0)$q$);
SELECT ddl_case('I', 'limit key: idle with no idle time', 'REFUSE perennial_run_limit_keys_counts',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), NULL, 6, 2, 0, 0)$q$);
SELECT ddl_case('I', 'limit key: an idle time while a place is held', 'REFUSE perennial_run_limit_keys_counts',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), now(), 1, 1, 1, 0)$q$);
SELECT ddl_case('I', 'limit key: 0 places', 'REFUSE perennial_run_limit_keys_counts',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), now(), 1, 0, 0, 0)$q$);
SELECT ddl_case('I', 'limit key: 10,001 places', 'REFUSE perennial_run_limit_keys_counts',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), NULL, 1, 10001, 1, 0)$q$);
SELECT ddl_case('I', 'limit key: more holders than places', 'REFUSE perennial_run_limit_keys_counts',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), NULL, 1, 2, 3, 0)$q$);
SELECT ddl_case('I', 'limit key: a negative waiter count', 'REFUSE perennial_run_limit_keys_counts',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), NULL, 1, 2, 2, -1)$q$);
SELECT ddl_case('I', 'limit key: the same key twice', 'REFUSE perennial_run_limit_keys_pkey',
    $q$INSERT INTO perennial_run_limit_keys VALUES ('00000000-0000-7000-8000-0000000a0001', NULL, 1, 1, 1, 0)$q$);
SELECT ddl_case('I', 'limit place: held by a task run from now', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), '00000000-0000-7000-8000-0000000a1001', now(), NULL, 1, 1, 1)$q$);
SELECT ddl_case('I', 'limit place: held by a workflow run', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), uuidv7(), now(), NULL, 1, 1, 2)$q$);
SELECT ddl_case('I', 'limit place: free from a later time (a reuse delay)', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), NULL, NULL, now() + interval '1 hour', 6, 2, NULL)$q$);
SELECT ddl_case('I', 'limit place: a holder with no take time', 'REFUSE perennial_run_limit_places_holder_shape',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), uuidv7(), NULL, NULL, 1, 1, 1)$q$);
SELECT ddl_case('I', 'limit place: a holder with a reuse time', 'REFUSE perennial_run_limit_places_holder_shape',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), uuidv7(), now(), now(), 1, 1, 1)$q$);
SELECT ddl_case('I', 'limit place: no holder and no reuse time', 'REFUSE perennial_run_limit_places_holder_shape',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), NULL, NULL, NULL, 1, 1, NULL)$q$);
SELECT ddl_case('I', 'limit place: holder kind 3 (unknown)', 'REFUSE perennial_run_limit_places_holder_shape',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), uuidv7(), now(), NULL, 1, 1, 3)$q$);
SELECT ddl_case('I', 'limit place: a holder with no kind', 'REFUSE perennial_run_limit_places_holder_shape',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), uuidv7(), now(), NULL, 1, 1, NULL)$q$);
SELECT ddl_case('I', 'limit place: place 0', 'REFUSE perennial_run_limit_places_place_range',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), uuidv7(), now(), NULL, 1, 0, 1)$q$);
SELECT ddl_case('I', 'limit place: one member holds a second place', 'REFUSE perennial_run_limit_places_holder',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), '00000000-0000-7000-8000-0000000a1001', now(), NULL, 1, 2, 1)$q$);
SELECT ddl_case('I', 'waiter: a task run in the wait line', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_waiters VALUES ('00000000-0000-7000-8000-0000000a2001', '00000000-0000-7000-8000-0000000a0002', 1, 1, 1, 1)$q$);
SELECT ddl_case('I', 'waiter: a workflow run in the wait line', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_waiters VALUES (uuidv7(), '00000000-0000-7000-8000-0000000a0002', 2, 1, 2, 3)$q$);
SELECT ddl_case('I', 'waiter: subject kind 3 (unknown)', 'REFUSE perennial_run_limit_waiters_kind_known',
    $q$INSERT INTO perennial_run_limit_waiters VALUES (uuidv7(), '00000000-0000-7000-8000-0000000a0002', 3, 1, 3, 1)$q$);
SELECT ddl_case('I', 'waiter: one subject waits twice', 'REFUSE perennial_run_limit_waiters_subject_key',
    $q$INSERT INTO perennial_run_limit_waiters VALUES ('00000000-0000-7000-8000-0000000a2001', uuidv7(), 1, 1, 1, 1)$q$);
SELECT ddl_case('I', 'waiter: one arrival number twice in one key', 'REFUSE perennial_run_limit_waiters_pkey',
    $q$INSERT INTO perennial_run_limit_waiters VALUES (uuidv7(), '00000000-0000-7000-8000-0000000a0002', 1, 1, 1, 1)$q$);
SELECT ddl_case('I', 'task run: a limited task run (its limit and its key)', 'ACCEPT',
    ddl_task_run53_sql(1, p_limit => '1', p_limit_key => 'uuidv7()'));
SELECT ddl_case('I', 'task run: a limit with no key', 'REFUSE perennial_task_runs_limit_pair',
    ddl_task_run53_sql(1, p_limit => '1'));
SELECT ddl_case('I', 'task run: a key with no limit', 'REFUSE perennial_task_runs_limit_pair',
    ddl_task_run53_sql(1, p_limit_key => 'uuidv7()'));
SELECT ddl_case('I', 'run: a limited workflow run (its limit and its key)', 'ACCEPT',
    ddl_run53_sql(1, p_limit => '1', p_limit_key => 'uuidv7()'));
SELECT ddl_case('I', 'run: a limit with no key', 'REFUSE perennial_workflow_runs_limit_pair',
    ddl_run53_sql(1, p_limit => '1'));
SELECT ddl_case('I', 'run: a key with no limit', 'REFUSE perennial_workflow_runs_limit_pair',
    ddl_run53_sql(1, p_limit_key => 'uuidv7()'));

-- and (17): queue entry state 6, the limit facts of every entry
SELECT ddl_case('I', 'entry: an attempt in state 6 (its limit facts, its arrival number, its parked time)', 'ACCEPT',
    ddl_entry54_sql(1, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '7', p_parked => 'now()'));
SELECT ddl_case('I', 'entry: an attempt in state 6 with no parked time (it would be in the claim index)', 'REFUSE perennial_attempt_queue_parked_by_state',
    ddl_entry54_sql(1, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '7'));
SELECT ddl_case('I', 'entry: an attempt in state 6 with no arrival number', 'REFUSE perennial_attempt_queue_limit_wait_by_state',
    ddl_entry54_sql(1, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_parked => 'now()'));
SELECT ddl_case('I', 'entry: an attempt in state 6 with no limit facts (only a limited entry waits)', 'REFUSE perennial_attempt_queue_limit_pair',
    ddl_entry54_sql(1, 6, p_wait_seq => '7', p_parked => 'now()'));
SELECT ddl_case('I', 'entry: a waiting attempt (state 1) with an arrival number', 'REFUSE perennial_attempt_queue_limit_wait_by_state',
    ddl_entry54_sql(1, 1, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '7'));
SELECT ddl_case('I', 'entry: a waiting attempt (state 1) with a parked time', 'REFUSE perennial_attempt_queue_parked_by_state',
    ddl_entry54_sql(1, 1, p_parked => 'now()'));
SELECT ddl_case('I', 'entry: an attempt in state 6 with a worker', 'REFUSE perennial_attempt_queue_worker_by_state',
    ddl_entry54_sql(1, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '7', p_parked => 'now()',
                    p_worker => '7'));
SELECT ddl_case('I', 'entry: an attempt in state 6 with a queue permit', 'REFUSE perennial_attempt_queue_permits_only_when_claimed_or_begun',
    ddl_entry54_sql(1, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '7', p_parked => 'now()',
                    p_stripe => '1'));
SELECT ddl_case('I', 'entry: a step attempt (origin 4) in state 6 with its owner run', 'ACCEPT',
    ddl_entry54_sql(1, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '8', p_parked => 'now()',
                    p_origin => '4', p_owner => 'uuidv7()'));
SELECT ddl_case('I', 'entry: a wake-up in state 6 with its run''s next timer in deadline', 'ACCEPT',
    ddl_entry54_sql(2, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '9', p_parked => 'now()',
                    p_deadline => $x$now() + interval '1 day'$x$));
SELECT ddl_case('I', 'entry: a wake-up in state 6 with no timer (a run with no deadline and no end request)', 'ACCEPT',
    ddl_entry54_sql(2, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '10', p_parked => 'now()'));
SELECT ddl_case('I', 'entry: a waiting wake-up (state 1) with a deadline (only state 6 holds a timer)', 'REFUSE perennial_wake_up_queue_deadline_by_state',
    ddl_entry54_sql(2, 1, p_deadline => $x$now() + interval '1 day'$x$));
SELECT ddl_case('I', 'entry: a parked wake-up (state 4)', 'REFUSE perennial_wake_up_queue_parked_by_state',
    ddl_entry54_sql(2, 4, p_parked => 'now()'));
SELECT ddl_case('I', 'entry: state 8 (unknown; 7 arrives when due, part J)', 'REFUSE perennial_attempt_queue_state_known',
    ddl_entry54_sql(1, 8, p_claims => '1'));
SELECT ddl_case('I', 'entry: a limited waiting attempt (state 1: it holds its place)', 'ACCEPT',
    ddl_entry54_sql(1, 1, p_limit => '1', p_limit_key => 'uuidv7()'));
SELECT ddl_case('I', 'entry: a limit with no key', 'REFUSE perennial_attempt_queue_limit_pair',
    ddl_entry54_sql(1, 1, p_limit => '1'));
SELECT ddl_case('I', 'the claim indexes leave state 6 out (the attempt queue and the wake-up queue)', 'ACCEPT', $q$DO $d$ BEGIN
        IF NOT (pg_get_indexdef('perennial_attempt_queue_claim'::regclass) LIKE '%(claimed_at IS NULL) AND (parked_at IS NULL)%'
                AND pg_get_indexdef('perennial_wake_up_queue_claim'::regclass) LIKE '%(claimed_at IS NULL) AND (parked_at IS NULL)%'
                AND pg_get_indexdef('perennial_wake_up_queue_deadline'::regclass) LIKE '%WHERE (deadline IS NOT NULL)%') THEN
            RAISE check_violation USING CONSTRAINT = 'claim_index_admits_state_6';
        END IF;
    END $d$$q$);

-- (16): the end request as a wait member
SELECT ddl_case('I', 'run: an end request consumed by a wake-up (its rank) and not received', 'ACCEPT',
    ddl_run53_sql(1, p_cancel_seq => '21', p_window_end => $x$now() + interval '1 hour'$x$, p_rank => '4'));
SELECT ddl_case('I', 'run: the rank of an end request is gone', 'REFUSE undefined_column:end_request_rank',
    $q$INSERT INTO perennial_workflow_runs (end_request_rank) VALUES (4)$q$);
SELECT ddl_case('I', 'run: the event of an end request is gone', 'REFUSE undefined_column:end_request_event_seq',
    $q$INSERT INTO perennial_workflow_runs (end_request_event_seq) VALUES (21)$q$);
SELECT ddl_case('I', 'run: the CHECK end_request_shape is gone', 'ACCEPT',
    $q$DO $d$ BEGIN IF EXISTS (SELECT 1 FROM ddl_check_rules() WHERE conname = 'perennial_workflow_runs_end_request_shape')
        OR NOT EXISTS (SELECT 1 FROM ddl_check_rules() WHERE conname = 'perennial_workflow_runs_end_window_shape') THEN
        RAISE check_violation USING CONSTRAINT = 'end_request_shape_still_there'; END IF; END $d$$q$);
SELECT ddl_case('I', 'run: the column names are gone: no cancel_window_ends_at', 'REFUSE undefined_column:cancel_window_ends_at',
    $q$INSERT INTO perennial_workflow_runs (cancel_window_ends_at) VALUES (now())$q$);
SELECT ddl_case('I', 'step: a wait for first on the end request only', 'ACCEPT',
    ddl_step53_sql(13, 3, p_names_end => 'true'));
SELECT ddl_case('I', 'step: a wait for first with no member and not on the end request', 'REFUSE perennial_workflow_run_steps_wait_shape',
    ddl_step53_sql(13, 3, p_names_end => 'false'));
SELECT ddl_case('I', 'step: names_end_request is gone', 'REFUSE undefined_column:names_end_request',
    $q$INSERT INTO perennial_workflow_run_steps (names_end_request) VALUES (true)$q$);
SELECT ddl_case('I', 'step: a wait for all with early members (a signal and the end request)', 'ACCEPT',
    ddl_step53_sql(14, 3, p_members => $x$'{3,4}'$x$, p_remaining => '2', p_signals => $x$'{7}'$x$,
                   p_names_end => 'true'));
SELECT ddl_case('I', 'step: a wait for all with no work member (early members only)', 'REFUSE perennial_workflow_run_steps_wait_shape',
    ddl_step53_sql(14, 3, p_signals => $x$'{7}'$x$, p_names_end => 'true'));
SELECT ddl_case('I', 'step: stop steps names the end request signal', 'REFUSE perennial_workflow_run_steps_signals_by_kind',
    ddl_step53_sql(15, 3, p_members => $x$'{3}'$x$, p_remaining => '1', p_names_end => 'true'));
SELECT ddl_case('I', 'step: a sleep names the end request signal', 'REFUSE perennial_workflow_run_steps_signals_by_kind',
    ddl_step53_sql(5, 3, p_due => 'now()', p_names_end => 'true'));
SELECT ddl_case('I', 'step: stop steps with a signal', 'REFUSE perennial_workflow_run_steps_signals_by_kind',
    ddl_step53_sql(15, 3, p_members => $x$'{3}'$x$, p_remaining => '1', p_signals => $x$'{7}'$x$));
SELECT ddl_case('I', 'step: kind 12 (the cancel request delivery) is retired #2', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(21, 4));
SELECT ddl_case('I', 'step: kind 16 (the bounded start) is retired #2', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(20, 3));
SELECT ddl_case('I', 'operator command: an end request answered window shortened (answer 4, retired)', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 11, 4, NULL, 'sooner')$q$);

-- (27): the recorded calls to other runs, origin 7
SELECT ddl_case('I', 'step: a send (18), completed, names its task run', 'ACCEPT',
    ddl_step53_sql(18, 4, p_task => true));
SELECT ddl_case('I', 'step: a send, failed (a recorded refusal), no task run', 'ACCEPT',
    ddl_step53_sql(18, 5));
SELECT ddl_case('I', 'step: a send, completed, no task run', 'REFUSE perennial_workflow_run_steps_reach_record_shape',
    ddl_step53_sql(18, 4));
SELECT ddl_case('I', 'step: a send, failed, with a task run', 'REFUSE perennial_workflow_run_steps_reach_record_shape',
    ddl_step53_sql(18, 5, p_task => true));
SELECT ddl_case('I', 'step: a send not written ended (started)', 'REFUSE perennial_workflow_run_steps_reach_record_shape',
    ddl_step53_sql(18, 3, p_task => true));
SELECT ddl_case('I', 'step: a start (19), completed, names its run', 'ACCEPT',
    ddl_step53_sql(19, 4, p_target => 'uuidv7()'));
SELECT ddl_case('I', 'step: a start, completed, no run', 'REFUSE perennial_workflow_run_steps_reach_record_shape',
    ddl_step53_sql(19, 4));
SELECT ddl_case('I', 'step: a start, failed, with a run', 'REFUSE perennial_workflow_run_steps_reach_record_shape',
    ddl_step53_sql(19, 5, p_target => 'uuidv7()'));
SELECT ddl_case('I', 'step: a signal (20), completed, names its target', 'ACCEPT',
    ddl_step53_sql(16, 4, p_target => 'uuidv7()'));
SELECT ddl_case('I', 'step: a signal, failed (a recorded refusal), names its target', 'ACCEPT',
    ddl_step53_sql(16, 5, p_target => 'uuidv7()'));
SELECT ddl_case('I', 'step: a signal with no target', 'REFUSE perennial_workflow_run_steps_reach_record_shape',
    ddl_step53_sql(16, 4));
SELECT ddl_case('I', 'step: a signal or start (21), completed, names its run', 'ACCEPT',
    ddl_step53_sql(12, 4, p_target => 'uuidv7()'));
SELECT ddl_case('I', 'step: a signal or start, failed, no run', 'ACCEPT',
    ddl_step53_sql(12, 5));
SELECT ddl_case('I', 'step: a signal or start, completed, no run', 'REFUSE perennial_workflow_run_steps_reach_record_shape',
    ddl_step53_sql(12, 4));
SELECT ddl_case('I', 'step: a send in a graph', 'REFUSE perennial_workflow_run_steps_durable_wait_kinds',
    ddl_step53_sql(18, 4, p_segment => 'NULL', p_task => true));
SELECT ddl_case('I', 'step: a target on a queued task step', 'REFUSE perennial_workflow_run_steps_target_by_kind',
    ddl_step53_sql(1, 3, p_task => true, p_target => 'uuidv7()'));
SELECT ddl_case('I', 'step: a task run on a start step', 'REFUSE perennial_workflow_run_steps_task_by_kind',
    ddl_step53_sql(19, 4, p_task => true, p_target => 'uuidv7()'));
SELECT ddl_case('I', 'step: kind 25 (unknown; 24 is the recorded command)', 'REFUSE perennial_workflow_run_steps_kind_known',
    ddl_step53_sql(25, 4));
SELECT ddl_case('I', 'task run: sent by a durable function (origin 7), with its sender run and step', 'ACCEPT',
    ddl_task_run53_sql(7));
SELECT ddl_case('I', 'task run: origin 7 with no sender', 'REFUSE perennial_task_runs_sent_by_shape',
    ddl_task_run53_sql(7, p_sent_by => 'NULL', p_sent_by_step => 'NULL'));
SELECT ddl_case('I', 'task run: a sender on a plain send (origin 1)', 'REFUSE perennial_task_runs_sent_by_shape',
    ddl_task_run53_sql(1, p_sent_by => 'uuidv7()', p_sent_by_step => '9'));
SELECT ddl_case('I', 'task run: origin 7 with an owner run (it is lineage, not ownership)', 'REFUSE perennial_task_runs_owner_by_origin',
    ddl_task_run53_sql(7, p_owner => 'uuidv7()'));
SELECT ddl_case('I', 'task run: origin 7 with a business key (Once)', 'ACCEPT',
    ddl_task_run53_sql(7, p_key => 'uuidv7()'));
SELECT ddl_case('I', 'task run: origin 9 (unknown)', 'REFUSE perennial_task_runs_origin_known',
    ddl_task_run53_sql(9));
SELECT ddl_case('I', 'entry: an attempt of origin 7, no owner', 'ACCEPT',
    ddl_entry54_sql(1, 1, p_origin => '7'));
SELECT ddl_case('I', 'entry: an attempt of origin 7 with an owner run', 'REFUSE perennial_attempt_queue_attempt_shape',
    ddl_entry54_sql(1, 1, p_origin => '7', p_owner => 'uuidv7()'));
SELECT ddl_case('I', 'entry: origin 7 stopped by a task run cancel (cause 3)', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '3', 'now()', 7));
SELECT ddl_case('I', 'entry: origin 7 stopped by a run''s ending (cause 4: a run never stops what it sent)', 'REFUSE perennial_attempt_queue_stop_by_state',
    ddl_stop_entry_sql(1, 5, '4', 'now()', 7));

-- (14): hook targets
SELECT ddl_case('I', 'hook target: a task with a written deadline of 1 hour', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (11, 1, NULL, interval '1 hour', 1, 1)$q$);
SELECT ddl_case('I', 'hook target: a task with no deadline (EndHookDeadline NONE)', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (12, 1, NULL, NULL, 1, 2)$q$);
SELECT ddl_case('I', 'hook target: a workflow (bounded by its own run deadline)', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (13, NULL, 2, NULL, 2, NULL)$q$);
SELECT ddl_case('I', 'hook target: deadline kind 1 with no length', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (14, 1, NULL, NULL, 1, 1)$q$);
SELECT ddl_case('I', '/hook target: a zero deadline', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (15, 1, NULL, interval '0', 1, 1)$q$);
SELECT ddl_case('I', '/hook target: a negative deadline', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (16, 1, NULL, interval '-1 second', 1, 1)$q$);
SELECT ddl_case('I', 'hook target: a deadline of 30 days and 1 microsecond (30-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (17, 1, NULL, interval '30 days 0.000001 seconds', 1, 1)$q$);
SELECT ddl_case('I', 'hook target: NONE with a length', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (18, 1, NULL, interval '1 hour', 1, 2)$q$);
SELECT ddl_case('I', 'hook target: a workflow with a deadline kind', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (19, NULL, 2, NULL, 2, 2)$q$);
SELECT ddl_case('I', 'hook target: a workflow that also names a task', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (20, 1, 2, NULL, 2, NULL)$q$);
SELECT ddl_case('I', 'hook target: kind 3 (unknown)', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (21, NULL, NULL, NULL, 3, NULL)$q$);
SELECT ddl_case('I', 'hook target: the same target twice (the identity, NULLS NOT DISTINCT)', 'REFUSE perennial_hook_targets_identity',
    $q$INSERT INTO perennial_hook_targets VALUES (22, NULL, 2, NULL, 2, NULL)$q$);
SELECT ddl_case('I', 'step: a hook list on a send step (kinds 1 to 4 only)', 'REFUSE perennial_workflow_run_steps_hooks_shape',
    ddl_step53_sql(18, 4, p_task => true, p_hooks => $x$'{11}'$x$));
SELECT ddl_case('I', 'version: 8 run hook targets (HOOKS_PER_SUBJECT_MAXIMUM 8 here)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (304, 3, NULL, NULL, 1, 50, 4, 1, NULL, 2, '{11,12,13,11,12,13,11,12}', NULL, perennial_now(), 3)$q$);

-- (24): workflow run origins 4, 5, 6 with their lineage; the due time; the workflow run rerun command
SELECT ddl_case('I', 'run: a rerun (origin 4) with its source and its chain root', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '4', p_rerun_of => 'uuidv7()', p_rerun_root => 'uuidv7()'));
SELECT ddl_case('I', 'run: origin 4 with no source', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_origin => '4'));
SELECT ddl_case('I', 'run: a source on a caller''s start (origin 1)', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_rerun_of => 'uuidv7()', p_rerun_root => 'uuidv7()'));
SELECT ddl_case('I', 'run: a source with no chain root', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_origin => '4', p_rerun_of => 'uuidv7()'));
SELECT ddl_case('I', 'run: started by a durable function (origin 5), its run and step', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '5', p_started_by => 'uuidv7()', p_started_by_step => '9'));
SELECT ddl_case('I', 'run: origin 5 with no step', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_origin => '5', p_started_by => 'uuidv7()'));
SELECT ddl_case('I', 'run: a step end hook run (origin 6) in its subject''s tree at depth 1, no parent', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '6', p_depth => '1', p_root => 'uuidv7()', p_hook_of => 'uuidv7()',
                  p_hook_of_step => '4', p_hook_index => '1'));
SELECT ddl_case('I', 'run: a run end hook run (origin 6, no step), index 8', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '6', p_depth => '1', p_root => 'uuidv7()', p_hook_of => 'uuidv7()',
                  p_hook_index => '8'));
SELECT ddl_case('I', 'run: an end hook run at depth 0 (its own root)', 'REFUSE perennial_workflow_runs_parent_shape',
    ddl_run53_sql(1, p_origin => '6', p_hook_of => 'uuidv7()', p_hook_index => '1'));
SELECT ddl_case('I', 'run: an end hook run at depth 1 that is its own root', 'REFUSE perennial_workflow_runs_parent_shape',
    ddl_run53_sql(1, p_origin => '6', p_depth => '1', p_hook_of => 'uuidv7()', p_hook_index => '1'));
SELECT ddl_case('I', 'run: an end hook run with a parent (it is not a child)', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_origin => '6', p_depth => '1', p_root => 'uuidv7()', p_parent => 'uuidv7()',
                  p_parent_step => '2', p_hook_of => 'uuidv7()', p_hook_index => '1'));
SELECT ddl_case('I', 'run: origin 6 with no hook index', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_origin => '6', p_depth => '1', p_root => 'uuidv7()', p_hook_of => 'uuidv7()'));
SELECT ddl_case('I', 'run: hook index 9', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_origin => '6', p_depth => '1', p_root => 'uuidv7()', p_hook_of => 'uuidv7()',
                  p_hook_index => '9'));
SELECT ddl_case('I', 'run: a hook step on a caller''s start', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_hook_of_step => '4'));
SELECT ddl_case('I', 'run: a caller''s start at depth 1', 'REFUSE perennial_workflow_runs_parent_shape',
    ddl_run53_sql(1, p_depth => '1', p_root => 'uuidv7()'));
SELECT ddl_case('I', 'run: origin 7 (unknown for a workflow run)', 'REFUSE perennial_workflow_runs_origin_shape',
    ddl_run53_sql(1, p_origin => '7'));
SELECT ddl_case('I', 'run: a delayed start (due in 1 day) with a deadline 1 day after its due time', 'ACCEPT',
    ddl_run53_sql(1, p_due => $x$now() + interval '1 day'$x$, p_deadline => $x$now() + interval '2 days'$x$));
SELECT ddl_case('I', 'run: a deadline before the due time (it counts from the due time)', 'REFUSE perennial_workflow_runs_due_shape',
    ddl_run53_sql(1, p_due => $x$now() + interval '2 days'$x$, p_deadline => $x$now() + interval '1 day'$x$));
SELECT ddl_case('I', 'run: a deadline equal to the due time', 'REFUSE perennial_workflow_runs_due_shape',
    ddl_run53_sql(1, p_due => $x$'2026-12-06 12:00:00+00'$x$, p_started => $x$'2026-12-06 11:00:00+00'$x$,
                  p_deadline => $x$'2026-12-06 12:00:00+00'$x$));
SELECT ddl_case('I', 'run: a due time before the start', 'REFUSE perennial_workflow_runs_due_shape',
    ddl_run53_sql(1, p_due => $x$now() - interval '1 second'$x$));
SELECT ddl_case('I', 'run: no due time', 'REFUSE not_null:due_at',
    ddl_run53_sql(1, p_due => 'NULL'));
SELECT ddl_case('I', 'operator command: a rerun of a workflow run (kind 12), created, the new run in the detail', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 12, 3, '\x0123456789abcdef0123456789abcdef'::bytea, 'retry the run')$q$);
SELECT ddl_case('I', 'operator command: a workflow run rerun without the new run', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 12, 3, NULL, 'retry the run')$q$);
SELECT ddl_case('I', 'operator command: an end request (kind 11), recorded', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 11, 1, NULL, 'customer left')$q$);

-- and (5): caller command kinds
SELECT ddl_case('I', 'caller command: a queued signal or start (kind 5)', 'ACCEPT',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), NULL, 5, 1, NULL, '\x00', NULL)$q$);
SELECT ddl_case('I', 'caller command: a queued start batch (kind 6), one row for the batch', 'ACCEPT',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), NULL, 6, 1, NULL, '\x00', NULL)$q$);
SELECT ddl_case('I', 'caller command: an applied send batch of a limited task (kind 7)', 'ACCEPT',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), now(), 7, 2, 1, NULL, NULL)$q$);
SELECT ddl_case('I', 'caller command: a queued workflow run rerun (kind 8: a rerun of a limited workflow is queued, 2.16)', 'ACCEPT',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), NULL, 8, 1, NULL, '\x00', NULL)$q$);
SELECT ddl_case('I', 'caller command: kind 9 (unknown)', 'REFUSE perennial_caller_commands_kind_known',
    $q$INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), NULL, 9, 1, NULL, '\x00', NULL)$q$);

-- (5): the task name and the origin of a task run end
SELECT ddl_case('I', 'end: a failed end of a task run sent by a durable function (origin 7)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 9, 1, 1, 19, NULL, 2, 1, 1, 7, 'boom', NULL, NULL)$q$);
SELECT ddl_case('I', 'end: a step end (origin 4, outside the not-completed list)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 9, 1, 1, 19, NULL, 2, 1, 1, 4, NULL, NULL, NULL)$q$);
SELECT ddl_case('I', '/end: origin 9 (unknown)', 'REFUSE perennial_task_run_ends_origin_known',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 9, 1, 1, 19, NULL, 1, 1, 1, 9, NULL, NULL, NULL)$q$);
SELECT ddl_case('I', 'end: no origin', 'REFUSE not_null:origin',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 9, 1, 1, 19, NULL, 1, 1, 1, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('I', 'end: no task name', 'REFUSE not_null:task_name_id',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, NULL, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, NULL, NULL)$q$);

-- (5): trace facts
SELECT ddl_case('I', 'run: a trace id with a 100-byte carrier', 'ACCEPT',
    ddl_run53_sql(1, p_trace => 'uuidv7()', p_carrier => $x$repeat('t', 100)$x$));
SELECT ddl_case('I', 'run: a trace id with no carrier', 'REFUSE perennial_workflow_runs_trace_pair',
    ddl_run53_sql(1, p_trace => 'uuidv7()'));
SELECT ddl_case('I', 'run: a carrier of 4,097 bytes (TRACE_CARRIER_MAXIMUM 4,096 here)', 'REFUSE perennial_workflow_runs_trace_carrier_length',
    ddl_run53_sql(1, p_trace => 'uuidv7()', p_carrier => $x$repeat('t', 4097)$x$));
SELECT ddl_case('I', 'task run: a carrier of 4,096 bytes', 'ACCEPT',
    ddl_task_run53_sql(1, p_carrier => $x$repeat('t', 4096)$x$));
SELECT ddl_case('I', 'task run: a carrier of 4,097 bytes', 'REFUSE perennial_task_runs_trace_carrier_length',
    ddl_task_run53_sql(1, p_carrier => $x$repeat('t', 4097)$x$));

-- (3): the progress save count
SELECT ddl_case('I', 'progress: the first save (save count 1) (removed: the progress row)', 'REFUSE undefined_table:perennial_task_run_progress',
    $q$INSERT INTO perennial_task_run_progress VALUES (uuidv7(), 7, now(), 1, 1, '\x00')$q$);
SELECT ddl_case('I', 'progress: save count 0 (removed: the progress row)', 'REFUSE undefined_table:perennial_task_run_progress',
    $q$INSERT INTO perennial_task_run_progress VALUES (uuidv7(), 7, now(), 0, 1, '\x00')$q$);
SELECT ddl_case('I', 'progress: no save count (removed: the progress row)', 'REFUSE undefined_table:perennial_task_run_progress',
    $q$INSERT INTO perennial_task_run_progress VALUES (uuidv7(), 7, now(), NULL, 1, '\x00')$q$);

-- and (19): schedule pauses, fire records, the fire record window, the schedule state
SELECT ddl_case('I', 'schedule pause: one paused schedule (removed: the schedule pause table)', 'REFUSE undefined_table:perennial_schedule_pauses',
    $q$INSERT INTO perennial_schedule_pauses VALUES (uuidv7(), now(), 1)$q$);
SELECT ddl_case('I', 'schedule pause: a second pause of one schedule (removed: the schedule pause table)', 'REFUSE undefined_table:perennial_schedule_pauses',
    $q$INSERT INTO perennial_schedule_pauses VALUES (uuidv7(), now(), 1)$q$);
SELECT ddl_case('I', 'removed: fire record: fired by the scheduler, its run', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 10:00:00+00', now(), 1, 1, 0, 1, 1, NULL)$q$);
SELECT ddl_case('I', 'removed: fire record: fired by fire_slot, its run and its command, 3 skipped before', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), uuidv7(), '2026-12-06 11:00:00+00', now(), 1, 1, 3, 2, 1, NULL)$q$);
SELECT ddl_case('I', 'removed: fire record: refused, cause 1 (id range closed)', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (NULL, NULL, '2026-12-06 12:00:00+00', now(), 1, 1, 0, 1, 2, 1)$q$);
SELECT ddl_case('I', 'removed: fire record: refused, cause 4 (value over the registered limit)', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (NULL, NULL, '2026-12-06 13:00:00+00', now(), 1, 1, 0, 1, 2, 4)$q$);
SELECT ddl_case('I', 'removed: fire record: cause 5 (the design''s limit cause; a limited target waits)', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (NULL, NULL, '2026-12-06 14:00:00+00', now(), 1, 1, 0, 1, 2, 5)$q$);
SELECT ddl_case('I', 'removed: fire record: fired with a refusal cause', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 15:00:00+00', now(), 1, 1, 0, 1, 1, 1)$q$);
SELECT ddl_case('I', 'removed: fire record: refused with a run', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 16:00:00+00', now(), 1, 1, 0, 1, 2, 1)$q$);
SELECT ddl_case('I', 'removed: fire record: fired by fire_slot with no command', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 17:00:00+00', now(), 1, 1, 0, 2, 1, NULL)$q$);
SELECT ddl_case('I', 'removed: fire record: a negative skipped count', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 18:00:00+00', now(), 1, 1, -1, 1, 1, NULL)$q$);
SELECT ddl_case('I', 'removed: fire record: outcome 3 (unknown)', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 19:00:00+00', now(), 1, 1, 0, 1, 3, NULL)$q$);
SELECT ddl_case('I', 'removed: fire record: fired_by 3 (unknown)', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 20:00:00+00', now(), 1, 1, 0, 3, 1, NULL)$q$);
SELECT ddl_case('I', 'removed: fire record: two records of one fire time', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, '2026-12-06 10:00:00+00', now(), 1, 1, 0, 1, 1, NULL)$q$);
SELECT ddl_case('I', 'cluster settings: batches_at_once 1,825 in the place of the removed fire record window (the one row replaced)', 'ACCEPT',
    $q$DO $d$ BEGIN
        DELETE FROM perennial_cluster_settings;
        INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 7, NULL, 30, 30, 30, 1825, gen_random_uuid());
    END $d$$q$);
SELECT ddl_case('I', 'removed: the fire record window: no column schedule_fire_record_days', 'REFUSE undefined_column:schedule_fire_record_days',
    $q$INSERT INTO perennial_cluster_settings (schedule_fire_record_days) VALUES (30)$q$);
SELECT ddl_case('I', 'cluster settings: batches_at_once 10,001 (the bound is 10,000)', 'REFUSE perennial_cluster_settings_batches_range',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 7, NULL, 30, 30, 30, 10001, gen_random_uuid())$q$);
SELECT ddl_case('I', '/schedule state: a resumed schedule (resumed_at) with 4 fire times skipped since its last fire', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_state VALUES (1, now(), now(), now(), NULL, uuidv7(), NULL, 1, 4, 1, decode(repeat('ab', 32), 'hex'), now(), false)$q$);
SELECT ddl_case('I', 'schedule state: a negative skipped count', 'REFUSE perennial_schedule_state_skipped_nonnegative',
    $q$INSERT INTO perennial_schedule_state VALUES (2, now(), NULL, NULL, NULL, NULL, NULL, 0, -1, 1, decode(repeat('ab', 32), 'hex'), now(), false)$q$);

-- and (3): the drain request of a worker
SELECT ddl_case('I', 'worker: a live worker with a drain request and its command', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (401, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, now(), uuidv7(), 1, 'h', 'p', '\x00', 1)$q$);
SELECT ddl_case('I', 'worker: a drain time with no command', 'REFUSE perennial_workers_drain_pair',
    $q$INSERT INTO perennial_workers VALUES (402, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, now(), NULL, 1, 'h', 'p', '\x00', 1)$q$);
SELECT ddl_case('I', 'worker: no column stop_requested_at ("stop request" names the request to an attempt)', 'REFUSE undefined_column:stop_requested_at',
    $q$INSERT INTO perennial_workers (stop_requested_at) VALUES (now())$q$);

-- (9): operator commands on subjects with an integer id
SELECT ddl_case('I', 'operator command: a drain request of worker 7 (kind 13), applied', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 7, NULL, 13, 1, NULL, 'deploy')$q$);
SELECT ddl_case('I', 'operator command: a drain request with a uuid subject', 'REFUSE perennial_operator_commands_subject_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), 7, NULL, 13, 1, NULL, 'deploy')$q$);
SELECT ddl_case('I', 'operator command: a pause of a workflow run with a subject number', 'REFUSE perennial_operator_commands_subject_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), 7, NULL, 1, 1, NULL, 'maintenance')$q$);
SELECT ddl_case('I', 'operator command: a pause of a workflow run with no subject', 'REFUSE perennial_operator_commands_subject_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), NULL, NULL, 1, 1, NULL, 'maintenance')$q$);
SELECT ddl_case('I', 'operator command: a schedule pause (kind 14), applied', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 14, 1, NULL, 'holiday')$q$);
SELECT ddl_case('I', 'operator command: a schedule resume (kind 15), applied', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 15, 1, NULL, 'back')$q$);
SELECT ddl_case('I', 'operator command: a fire_slot (kind 16), a run created, its id in the detail', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 16, 3, '\x0123456789abcdef0123456789abcdef'::bytea, 'by hand')$q$);
SELECT ddl_case('I', 'operator command: a fire_slot answered applied (1)', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 16, 1, NULL, 'by hand')$q$);
SELECT ddl_case('I', 'operator command: kind 24 (unknown; 23 is the version move)', 'REFUSE perennial_operator_commands_answer_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 24, 1, NULL, 'unknown')$q$);

-- (13): the join node (graph only), and that a join node passes every other step CHECK
SELECT ddl_case('I', 'step: a join node, pending, with its three counters', 'ACCEPT',
    ddl_step53_sql(17, 1, p_segment => 'NULL'));
SELECT ddl_case('I', 'step: a join node, succeeded (its end time and rank)', 'ACCEPT',
    ddl_step53_sql(17, 4, p_segment => 'NULL', p_started_at => 'NULL'));
SELECT ddl_case('I', 'step: a join node, skipped', 'ACCEPT',
    ddl_step53_sql(17, 6, p_segment => 'NULL', p_started_at => 'NULL'));
SELECT ddl_case('I', 'step: a join node, cancelled by the run''s ending', 'ACCEPT',
    ddl_step53_sql(17, 7, p_segment => 'NULL', p_started_at => 'NULL'));
SELECT ddl_case('I', 'step: a join node, ready (it never waits for a start)', 'REFUSE perennial_workflow_run_steps_join_node_shape',
    ddl_step53_sql(17, 2, p_segment => 'NULL'));
SELECT ddl_case('I', 'step: a join node, started', 'REFUSE perennial_workflow_run_steps_join_node_shape',
    ddl_step53_sql(17, 3, p_segment => 'NULL'));
SELECT ddl_case('I', 'step: a join node, failed (it is skipped, never failed)', 'REFUSE perennial_workflow_run_steps_join_node_shape',
    ddl_step53_sql(17, 5, p_segment => 'NULL', p_started_at => 'NULL'));
SELECT ddl_case('I', 'step: a join node in a durable run', 'REFUSE perennial_workflow_run_steps_join_node_shape',
    ddl_step53_sql(17, 1));
SELECT ddl_case('I', 'step: a join node with a static input', 'REFUSE perennial_workflow_run_steps_join_node_shape',
    ddl_step53_sql(17, 1, p_segment => 'NULL', p_static => $x$'\x00'$x$));
SELECT ddl_case('I', 'step: a join node without its counters', 'REFUSE perennial_workflow_run_steps_join_node_shape',
    ddl_step53_sql(17, 1, p_segment => 'NULL', p_counters => 'NULL'));
SELECT ddl_case('I', 'step: a join node with a task run', 'REFUSE perennial_workflow_run_steps_task_by_kind',
    ddl_step53_sql(17, 1, p_segment => 'NULL', p_task => true));
SELECT ddl_case('I', 'step: a join node with a hook list (a node''s hooks are in the shape)', 'REFUSE perennial_workflow_run_steps_hooks_shape',
    ddl_step53_sql(17, 1, p_segment => 'NULL', p_hooks => $x$'{11}'$x$));
SELECT ddl_case('I', 'step: a join node with a due time', 'REFUSE perennial_workflow_run_steps_due_by_kind',
    ddl_step53_sql(17, 1, p_segment => 'NULL', p_due => 'now()'));

-- and (11): exclusive leases
SELECT ddl_case('I', 'exclusive lease: held, token 1, no renew yet (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '30 seconds', now(), now(), NULL, 1, 0, 'feed-relay', 'host-a')$q$);
SELECT ddl_case('I', 'exclusive lease: released (a take of it is at once) (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '1 hour', now(), now(), now(), 7, 12, 'reports', 'host-b')$q$);
SELECT ddl_case('I', 'exclusive lease: token 0 (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '30 seconds', now(), now(), NULL, 0, 0, 'l0', 'h')$q$);
SELECT ddl_case('I', 'exclusive lease: a negative renew count (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '30 seconds', now(), now(), NULL, 1, -1, 'l1', 'h')$q$);
SELECT ddl_case('I', 'exclusive lease: a length of 999 milliseconds (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '0.999 seconds', now(), now(), NULL, 1, 0, 'l2', 'h')$q$);
SELECT ddl_case('I', 'exclusive lease: a length of 1 hour and 1 second (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '1 hour 1 second', now(), now(), NULL, 1, 0, 'l3', 'h')$q$);
SELECT ddl_case('I', 'exclusive lease: released before its take (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '30 seconds', now(), now(), now() - interval '1 second', 1, 0, 'l4', 'h')$q$);
SELECT ddl_case('I', 'exclusive lease: an empty name (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '30 seconds', now(), now(), NULL, 1, 0, '', 'h')$q$);
SELECT ddl_case('I', 'exclusive lease: a holder name of 256 bytes (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '30 seconds', now(), now(), NULL, 1, 0, 'l5', repeat('h', 256))$q$);
SELECT ddl_case('I', 'exclusive lease: a second row of one name (removed: the exclusive lease)', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases VALUES (uuidv7(), interval '30 seconds', now(), now(), NULL, 2, 0, 'feed-relay', 'host-c')$q$);
SELECT ddl_case('I', 'no table perennial_leases ("lease" alone names the claim lease)', 'REFUSE undefined_table:perennial_leases',
    $q$INSERT INTO perennial_leases VALUES (1)$q$);

-- (3): the end position of a workflow run
SELECT ddl_case('I', 'run: completed, with its end position', 'ACCEPT',
    ddl_run53_sql(7, p_ended_at => 'now()', p_outcome => $x$'\x01'$x$));
SELECT ddl_case('I', 'run: completed, with no end position', 'REFUSE perennial_workflow_runs_ended_xact_by_end',
    ddl_run53_sql(7, p_ended_at => 'now()', p_outcome => $x$'\x01'$x$, p_ended_xact => 'NULL'));
SELECT ddl_case('I', 'run: an open run with an end position', 'REFUSE perennial_workflow_runs_ended_xact_by_end',
    ddl_run53_sql(1, p_ended_xact => '1'));

-- (4): the event kinds
SELECT ddl_case('I', 'event: kind 8 (end requested) is retired', 'REFUSE perennial_workflow_run_events_kind_known',
    ddl_event53_sql(13, 'NULL'));
SELECT ddl_case('I', 'event: kind 9 (cancel window shortened) is retired', 'REFUSE perennial_workflow_run_events_kind_known',
    ddl_event53_sql(12, 'NULL'));
SELECT ddl_case('I', 'event: kind 10 (cancel request delivered) is retired', 'REFUSE perennial_workflow_run_events_kind_known',
    ddl_event53_sql(14, 'NULL'));
SELECT ddl_case('I', 'event: kind 10, an end hook not started at the depth limit (code 1)', 'ACCEPT', ddl_event53_sql(10, '1'));

------------------------------------------------------------------------------------------------------------------------
-- Part J: the CHECKs of. inserts this file before
-- the summary, and the summary counts it.
-- - the CHECKs of (each item's DDL; the tested DDL of its ), with the
-- quarantine reasons 13 to 15 (13 END_HOOK_TARGET_NOT_IN_CALLABLE_DEFINITIONS, the reason of v6 which did
-- not hold; 14 STEP_START_DEPLOYMENT_PROBLEM; 15 END_WAIT_TARGET_NOT_IN_CALLABLE_DEFINITIONS) and the operator command
-- kinds 17 to 22.
-- - and of API: queue entry state 7 (arrives when due) with arrives_at; the fire facts of a run of
-- origin 2; the refused-fire events; the cluster settings row without the fire record window.
-- - The attack fixes of (the dimension of the match key list).
-- Each case name starts with its amendment id. A refused case has one fault, so the named constraint is the first
-- failing CHECK (PostgreSQL tests CHECKs in name order).
------------------------------------------------------------------------------------------------------------------------
CREATE TABLE perennial_task_run_output_c1 PARTITION OF perennial_task_run_output FOR VALUES IN (1);
CREATE TABLE perennial_workflow_run_signal_replies_c3 PARTITION OF perennial_workflow_run_signal_replies FOR VALUES IN (3);

-- (16): the creating-run scope; the wait edges of a version; the cycle function on the rows of this check
SELECT ddl_case('J', 'task name: scope 3 (the creating run) on a queued task', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (801, 1, 7, 9302, 1, 1, 2, 3, 'v55.limited.creating', 1)$q$);
SELECT ddl_case('J', 'task name: scope 4 (unknown)', 'REFUSE perennial_task_names_run_limit_shape',
    $q$INSERT INTO perennial_task_names VALUES (802, 1, 7, 1, 1, 1, 2, 4, 'v55.limited.scope4', 1)$q$);
SELECT ddl_case('J', 'task name: scope 3 on a database step task', 'REFUSE perennial_task_names_run_limit_shape',
    $q$INSERT INTO perennial_task_names VALUES (803, 1, 7, 1, NULL, 2, NULL, 3, 'v55.limited.dbstep', NULL)$q$);
SELECT ddl_case('J', 'version: scope 3 (the creating run)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (901, 9, NULL, 9302, 1, 50, 1, 1, 3, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('J', 'version: scope 4 (unknown)', 'REFUSE perennial_workflow_versions_run_limit_shape',
    $q$INSERT INTO perennial_workflow_versions VALUES (902, 9, NULL, 1, 1, 50, 2, 1, 4, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('J', 'wait edge: creates and waits for a task', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 801, 1, 1, NULL)$q$);
SELECT ddl_case('J', 'wait edge: creates and waits for a child of a workflow', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 9, 1, 2, 1)$q$);
SELECT ddl_case('J', 'wait edge: waits for the end of a run of a workflow that it did not create', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 9, 2, 2, NULL)$q$);
SELECT ddl_case('J', 'wait edge: waits for the end of a task run', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 801, 2, 1, NULL)$q$);
SELECT ddl_case('J', 'wait edge: edge kind 3 (unknown)', 'REFUSE perennial_workflow_version_waits_kinds',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 802, 3, 1, NULL)$q$);
SELECT ddl_case('J', 'wait edge: target kind 3 (unknown)', 'REFUSE perennial_workflow_version_waits_kinds',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 802, 1, 3, NULL)$q$);
SELECT ddl_case('J', 'wait edge: the same edge twice', 'REFUSE perennial_workflow_version_waits_pkey',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 801, 1, 1, NULL)$q$);
SELECT ddl_case('J', 'wait edge: no edge kind', 'REFUSE not_null:edge_kind',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (901, 803, NULL, 1, NULL)$q$);
SELECT ddl_case('J', 'the cycle function finds the cycle of the limit ddl.seed.limit.creating_run: version 901 (limit 9302), which worker 7 serves, waits for the end of a run of its own workflow (edge kind 2: not tree-safe)', 'ACCEPT',
    $q$DO $d$ BEGIN
        INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id) VALUES (901, 7);
        IF perennial_limit_wait_cycle() IS DISTINCT FROM 'ddl.seed.limit.creating_run -> ddl.seed.limit.creating_run' THEN
            RAISE EXCEPTION USING ERRCODE = 'check_violation', CONSTRAINT = 'z1_cycle_not_found';
        END IF;
    END $d$$q$);
SELECT ddl_case('J', 'the cycle function is STABLE (it reads only registry rows; catalog)', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF (SELECT provolatile FROM pg_proc WHERE proname = 'perennial_limit_wait_cycle') <> 's' THEN
            RAISE EXCEPTION USING ERRCODE = 'check_violation', CONSTRAINT = 'z1_cycle_function_not_stable';
        END IF;
    END $d$$q$);
SELECT ddl_case('J', 'the same registry without the edges of kind 2: no cycle (the creating-run scope makes the tree safe)', 'ACCEPT',
    $q$DO $d$ BEGIN
        DELETE FROM perennial_workflow_version_waits WHERE workflow_version_id = 901 AND edge_kind = 2;
        IF perennial_limit_wait_cycle() IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'check_violation', CONSTRAINT = 'z1_tree_refused';
        END IF;
    END $d$$q$);

-- (10): quarantine reasons 13 to 15
SELECT ddl_case('J', 'run: quarantined, reason 14 (STEP_START_DEPLOYMENT_PROBLEM)', 'ACCEPT',
    ddl_run53_sql(3, p_quarantine => '14'));
SELECT ddl_case('J', 'run: quarantined, reason 15 (END_WAIT_TARGET_NOT_IN_CALLABLE_DEFINITIONS)', 'ACCEPT',
    ddl_run53_sql(3, p_quarantine => '15'));
SELECT ddl_case('J', 'run: quarantined, reason 24 (RESULT_DOES_NOT_READ_BACK)', 'ACCEPT',
    ddl_run53_sql(3, p_quarantine => '24'));
SELECT ddl_case('J', 'run: quarantined, reason 25 (RESULT_REFUSED_BY_VALUE_CODEC)', 'ACCEPT',
    ddl_run53_sql(3, p_quarantine => '25'));
SELECT ddl_case('J', 'run: quarantined, reason 32767 (unknown)', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run53_sql(3, p_quarantine => '32767'));
SELECT ddl_case('J', 'run: quarantined while ending, reason 14 (state 3 only)', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run53_sql(5, p_quarantine => '14', p_intended => '9', p_ending_at => 'now()', p_policy => '2'));
SELECT ddl_case('J', 'run: quarantined while paused, reason 15 (state 3 only)', 'REFUSE perennial_workflow_runs_quarantine_by_state',
    ddl_run53_sql(6, p_quarantine => '15', p_pause => '1'));
SELECT ddl_case('J', 'quarantine row: reason 15', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:01+00', 1, 1, 15, 3)$q$);
SELECT ddl_case('J', 'quarantine row: reason 32767 (unknown)', 'REFUSE perennial_workflow_run_quarantines_reason_known',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:01+00', 1, 1, 32767, 3)$q$);
SELECT ddl_case('J', 'event: a quarantine with reason 14', 'ACCEPT', ddl_event53_sql(2, '14'));
SELECT ddl_case('J', 'event: a quarantine with reason 15', 'ACCEPT', ddl_event53_sql(2, '15'));
SELECT ddl_case('J', 'event: a quarantine with reason 32767 (unknown)', 'REFUSE perennial_workflow_run_events_code_by_kind',
    ddl_event53_sql(2, '32767'));

-- (3): the state change causes of a timer while a run waits for a limit place
SELECT ddl_case('J', 'event: cause 21 (ending by the run deadline while it waited for a limit place)', 'ACCEPT',
    ddl_event53_sql(1, '21'));
SELECT ddl_case('J', 'event: cause 22 (ending by the end window while it waited for a limit place)', 'ACCEPT',
    ddl_event53_sql(1, '22'));
SELECT ddl_case('J', 'event: cause 29 (unknown; 23 to 28)', 'REFUSE perennial_workflow_run_events_code_by_kind',
    ddl_event53_sql(1, '29'));

-- (2): the index of EndedWorkflowRuns
SELECT ddl_case('J', 'the ended index of workflow runs parts child runs from the others (origin = 3, catalog)', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF position('(origin = 3)' IN pg_get_indexdef('perennial_workflow_runs_ended'::regclass)) = 0 THEN
            RAISE EXCEPTION USING ERRCODE = 'check_violation', CONSTRAINT = 'z8_predicate_missing';
        END IF;
    END $d$$q$);
SELECT ddl_case('J', 'the ended index keys are (workflow_version_id, state, (origin = 3), ended_at, ended_xact_id, id) (catalog)', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF position('(workflow_version_id, state, ((origin = 3)), ended_at, ended_xact_id, id)' IN pg_get_indexdef('perennial_workflow_runs_ended'::regclass)) = 0 THEN
            RAISE EXCEPTION USING ERRCODE = 'check_violation', CONSTRAINT = 'z8_keys_changed';
        END IF;
    END $d$$q$);

-- (13): queue entry state 7, arrives when due
SELECT ddl_case('J', 'entry: a limited attempt that arrives when due (state 7: parked_at, arrives_at = due_at)', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), uuidv7(), '2026-12-07 10:00+00', '2026-12-07 10:00+00', now(), 1, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: a limited wake-up that arrives when due', 'ACCEPT',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, run_limit_id, priority, state, retention_class_id) VALUES (uuidv7(), uuidv7(), '2026-12-07 10:00+00', '2026-12-07 10:00+00', now(), 1, 1, 50, 7, 3)$q$);
SELECT ddl_case('J', 'entry: state 7 with no arrival time', 'REFUSE perennial_attempt_queue_arrival_by_state',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), uuidv7(), now(), NULL, now(), 1, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: state 7 with an arrival time other than its due time', 'REFUSE perennial_attempt_queue_arrival_by_state',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), uuidv7(), '2026-12-07 10:00+00', '2026-12-07 10:01+00', now(), 1, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: an arrival time on a waiting entry (state 1)', 'REFUSE perennial_attempt_queue_arrival_by_state',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, arrives_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), now(), now(), 1, 1, 50, 1, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: state 7 with no parked_at (it would be in the claim index)', 'REFUSE perennial_attempt_queue_parked_by_state',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), uuidv7(), now(), now(), NULL, 1, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: state 7 of an unlimited run (it holds no key to arrive at)', 'REFUSE perennial_attempt_queue_limit_pair',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), NULL, now(), now(), now(), 1, 1, NULL, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: state 7 with a worker (claimed facts in a state with no claim)', 'REFUSE perennial_attempt_queue_worker_by_state',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), uuidv7(), now(), now(), now(), 1, 7, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: state 7 with a wait line number (only state 6 has one)', 'REFUSE perennial_attempt_queue_limit_wait_by_state',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, limit_wait_seq, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), uuidv7(), now(), now(), now(), 5, 1, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('J', 'entry: a state-7 attempt with no claim counted (claims 0, as states 1, 4 and 6)', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, deadline) VALUES (uuidv7(), uuidv7(), '2026-12-07 10:00+00', '2026-12-07 10:00+00', now(), 1, 1, 1, 50, 7, 1, 0, 1, 0, 1, '2026-12-07 11:00+00')$q$);
SELECT ddl_case('J', 'entry: a state-7 wake-up with a deadline (a wake-up has one in state 6 only)', 'REFUSE perennial_wake_up_queue_deadline_by_state',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, run_limit_id, priority, state, retention_class_id, deadline) VALUES (uuidv7(), uuidv7(), now(), now(), now(), 1, 1, 50, 7, 3, now() + interval '1 hour')$q$);
SELECT ddl_case('J', 'the arrival index of the attempt queue names arrives_at (catalog)', 'ACCEPT', $q$DO $d$ BEGIN
        IF position('WHERE (arrives_at IS NOT NULL)' IN pg_get_indexdef('perennial_attempt_queue_arrival_due'::regclass)) = 0 THEN
            RAISE EXCEPTION USING ERRCODE = 'check_violation', CONSTRAINT = 'd2_arrival_predicate';
        END IF;
    END $d$$q$);
SELECT ddl_case('J', 'the key arrival index of the attempt queue states run_limit_id IS NOT NULL', 'ACCEPT', $q$DO $d$ BEGIN
        IF position('run_limit_id IS NOT NULL' IN pg_get_indexdef('perennial_attempt_queue_arrival_by_key'::regclass)) = 0 THEN
            RAISE EXCEPTION USING ERRCODE = 'check_violation', CONSTRAINT = 'd2_key_predicate';
        END IF;
    END $d$$q$);

-- (19): inbox kinds 5 and 6, the end-wait members of a wait, recorded reads and replies, end waiters and notices
SELECT ddl_case('J', 'inbox: kind 5, another run ended', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, uuidv7(), NULL, NULL, 5, NULL, NULL, 1, NULL)$q$);
SELECT ddl_case('J', 'inbox: kind 5 with no run', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, NULL, NULL, NULL, 5, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('J', 'inbox: kind 6, a reply arrived (the replying run and the replied signal)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, uuidv7(), 7, NULL, 6, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('J', 'inbox: kind 6 with no signal', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, uuidv7(), NULL, NULL, 6, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('J', 'inbox: a step end with another run', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, uuidv7(), NULL, 4, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('J', 'inbox: kind 7 (unknown)', 'REFUSE perennial_workflow_run_inbox_shape_by_kind',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, uuidv7(), NULL, NULL, 7, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_case('J', 'step: a wait for first with a change member of fact 1 and its until', 'ACCEPT',
    regexp_replace(ddl_step53_sql(13, 3, p_members => $x$'{3}'$x$, p_due => 'now()'), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, change_target_ids, change_fact_kinds, change_value_name_ids)\1, ARRAY[uuidv7()], ARRAY[1]::smallint[], ARRAY[0])'));
SELECT ddl_case('J', 'step: a wait for all with two change members and a work member, and its until', 'ACCEPT',
    regexp_replace(ddl_step53_sql(14, 3, p_members => $x$'{3}'$x$, p_remaining => '3', p_due => 'now()'), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, change_target_ids, change_fact_kinds, change_value_name_ids)\1, ARRAY[uuidv7(), uuidv7()], ARRAY[1, 2]::smallint[], ARRAY[0, 0])'));
SELECT ddl_case('J', 'step: change members on a queued task step', 'REFUSE perennial_workflow_run_steps_change_members',
    regexp_replace(ddl_step53_sql(1, 3, p_task => true), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, change_target_ids, change_fact_kinds, change_value_name_ids)\1, ARRAY[uuidv7()], ARRAY[1]::smallint[], ARRAY[0])'));
SELECT ddl_case('J', 'step: an empty change member list', 'REFUSE perennial_workflow_run_steps_change_members',
    regexp_replace(ddl_step53_sql(13, 3, p_members => $x$'{3}'$x$, p_due => 'now()'), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, change_target_ids, change_fact_kinds, change_value_name_ids)\1, ''{}''::uuid[], ''{}''::smallint[], ''{}''::integer[])'));
SELECT ddl_case('J', 'step: a NULL change member', 'REFUSE perennial_workflow_run_steps_change_members',
    regexp_replace(ddl_step53_sql(13, 3, p_members => $x$'{3}'$x$, p_due => 'now()'), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, change_target_ids, change_fact_kinds, change_value_name_ids)\1, ARRAY[uuidv7(), NULL], ARRAY[1, 1]::smallint[], ARRAY[0, 0])'));
SELECT ddl_case('J', 'step: a recorded read of another run, written ended (kind 22, completed)', 'ACCEPT',
    ddl_step53_sql(11, 4));
SELECT ddl_case('J', 'step: a recorded read with a recorded refusal (kind 22, failed)', 'ACCEPT',
    ddl_step53_sql(11, 5));
SELECT ddl_case('J', 'step: a recorded read left started (kind 22, state 3)', 'REFUSE perennial_workflow_run_steps_read_reply_shape',
    ddl_step53_sql(11, 3));
SELECT ddl_case('J', 'step: a recorded read in a graph (no segment)', 'REFUSE perennial_workflow_run_steps_durable_wait_kinds',
    ddl_step53_sql(11, 4, p_segment => 'NULL'));
SELECT ddl_case('J', 'step: a reply, written ended (kind 10, completed)', 'ACCEPT', ddl_step53_sql(10, 4));
SELECT ddl_case('J', 'change waiter: a durable run waits for the end of a task run', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_publish_count,
        waiter_retention_class_id, target_kind, fact_kind) VALUES ('00000000-0000-7000-8000-00000000a001', uuidv7(), 4, 0, NULL, 3, 1, 1)$q$);
SELECT ddl_case('J', 'change waiter: target kind 3 (unknown)', 'REFUSE perennial_run_change_waiters_kind',
    $q$INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_publish_count,
        waiter_retention_class_id, target_kind, fact_kind) VALUES (uuidv7(), uuidv7(), 4, 0, NULL, 3, 3, 1)$q$);
SELECT ddl_case('J', 'change waiter: a negative step number', 'REFUSE perennial_run_change_waiters_step',
    $q$INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_publish_count,
        waiter_retention_class_id, target_kind, fact_kind) VALUES (uuidv7(), uuidv7(), -1, 0, NULL, 3, 2, 1)$q$);
SELECT ddl_case('J', 'change notice: an ended task run that owes its waiters an inbox item', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind) VALUES ('00000000-0000-7000-8000-00000000a001', now(), 0, 1, 1)$q$);
SELECT ddl_case('J', 'change notice: a second notice of one target and fact', 'REFUSE perennial_run_change_notices_pkey',
    $q$INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind) VALUES ('00000000-0000-7000-8000-00000000a001', now(), 0, 1, 1)$q$);
SELECT ddl_case('J', 'change notice: target kind 3 (unknown)', 'REFUSE perennial_run_change_notices_kind',
    $q$INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind) VALUES (uuidv7(), now(), 0, 3, 1)$q$);
SELECT ddl_case('J', 'wait answer: the answer of member 0 of an open wait for all', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wait_answers VALUES ('00000000-0000-7000-8000-00000000a002', now(), 4, 0, '\x00')$q$);
SELECT ddl_case('J', 'wait answer: the last member position (WAIT_MEMBER_MAXIMUM - 1)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wait_answers VALUES ('00000000-0000-7000-8000-00000000a002', now(), 4, 9999, '\x00')$q$);
SELECT ddl_case('J', 'wait answer: a second answer of one member', 'REFUSE perennial_workflow_run_wait_answers_pkey',
    $q$INSERT INTO perennial_workflow_run_wait_answers VALUES ('00000000-0000-7000-8000-00000000a002', now(), 4, 0, '\x00')$q$);
SELECT ddl_case('J', 'wait answer: a member position past WAIT_MEMBER_MAXIMUM - 1', 'REFUSE perennial_workflow_run_wait_answers_member',
    $q$INSERT INTO perennial_workflow_run_wait_answers VALUES (uuidv7(), now(), 4, 10000, '\x00')$q$);
SELECT ddl_case('J', 'wait answer: a negative member position', 'REFUSE perennial_workflow_run_wait_answers_member',
    $q$INSERT INTO perennial_workflow_run_wait_answers VALUES (uuidv7(), now(), 4, -1, '\x00')$q$);
SELECT ddl_case('J', 'wait answer: no answer', 'REFUSE not_null:answer',
    $q$INSERT INTO perennial_workflow_run_wait_answers VALUES (uuidv7(), now(), 4, 1, NULL)$q$);
SELECT ddl_case('J', 'the end waiter table is gone', 'REFUSE undefined_table:perennial_run_end_waiters',
    $q$INSERT INTO perennial_run_end_waiters VALUES (uuidv7(), uuidv7(), 4, 3, 1)$q$);
SELECT ddl_case('J', 'the end notice table is gone', 'REFUSE undefined_table:perennial_run_end_notices',
    $q$INSERT INTO perennial_run_end_notices VALUES (uuidv7(), now(), 1)$q$);

-- (6): the sender of a signal, signal replies
SELECT ddl_case('J', 'signal: sent by a durable function (its run and step)', 'ACCEPT',
    regexp_replace(replace(ddl_signal53_sql('uuidv7()', '1'), 'accept_answer, buffered_count, payload)', 'accept_answer, buffered_count, payload, sent_by_workflow_run_id, sent_by_step_seq)'),
                   '\)$', ', uuidv7(), 3)'));
SELECT ddl_case('J', 'signal: a sender run with no step', 'REFUSE perennial_workflow_run_signals_sent_by_pair',
    $q$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, sent_by_workflow_run_id, signal_seq, arrived_at, signal_name_id, sent_by_step_seq, retention_class_id, accept_answer, payload)
       VALUES (uuidv7(), uuidv7(), uuidv7(), md5('\x00')::uuid, uuidv7(), 1, now(), 1, NULL, 3, 1, '\x00')$q$);
SELECT ddl_case('J', 'reply: one reply to a received signal', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_signal_replies VALUES ('00000000-0000-7000-8000-00000000b001',
        '00000000-0000-7000-8000-00000000b002', 4, now(), 9, 3)$q$);
SELECT ddl_case('J', 'reply: a second reply to the same signal', 'REFUSE perennial_workflow_run_signal_replies_pkey',
    $q$INSERT INTO perennial_workflow_run_signal_replies VALUES ('00000000-0000-7000-8000-00000000b001',
        '00000000-0000-7000-8000-00000000b002', 4, now(), 10, 3)$q$);
SELECT ddl_case('J', 'reply: a reply to another signal of the same run', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_signal_replies VALUES ('00000000-0000-7000-8000-00000000b001',
        '00000000-0000-7000-8000-00000000b003', 5, now(), 11, 3)$q$);
SELECT ddl_case('J', 'reply: no step', 'REFUSE not_null:step_seq',
    $q$INSERT INTO perennial_workflow_run_signal_replies VALUES (uuidv7(), uuidv7(), 6, now(), NULL, 3)$q$);

-- (11): queue pauses, run limit growths, operator command kinds 17 to 22
SELECT ddl_case('J', 'queue pause: one paused queue', 'ACCEPT',
    $q$INSERT INTO perennial_queue_pauses VALUES (uuidv7(), now(), 1)$q$);
SELECT ddl_case('J', 'queue pause: a second pause of one queue (the pause is ON CONFLICT DO NOTHING)', 'REFUSE perennial_queue_pauses_pkey',
    $q$INSERT INTO perennial_queue_pauses VALUES (uuidv7(), now(), 1)$q$);
SELECT ddl_case('J', 'operator command: a queue pause (kind 17, the queue id)', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 17, 1, NULL, 'r')$q$);
SELECT ddl_case('J', 'operator command: a queue resume (kind 18)', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 18, 1, NULL, 'r')$q$);
SELECT ddl_case('J', 'operator command: a queue pause named by a uuid', 'REFUSE perennial_operator_commands_subject_by_kind',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 17, 1, NULL, 'r')$q$);
SELECT ddl_case('J', 'operator command: a run limit change of max_open (kind 19, the run limit id)', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 1, NULL, 19, 1, NULL, 'r')$q$);
SELECT ddl_case('J', 'growth: the grow pass of one limit, no key grown yet', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_growths VALUES (1, uuidv7(), NULL)$q$);
SELECT ddl_case('J', 'growth: a second growth row of one limit (the command updates the row)', 'REFUSE perennial_run_limit_growths_pkey',
    $q$INSERT INTO perennial_run_limit_growths VALUES (1, uuidv7(), uuidv7())$q$);
SELECT ddl_case('J', 'operator command: a schedule create (kind 20, the schedule name id)', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 5, NULL, 20, 1, NULL, 'r')$q$);
SELECT ddl_case('J', 'operator command: a schedule remove (kind 21)', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 5, NULL, 8, 1, NULL, 'r')$q$);
SELECT ddl_case('J', '/operator command: a schedule change (kind 22)', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 5, NULL, 7, 1, NULL, 'r')$q$);

-- C20 (13): stored schedule definitions with their fire options
SELECT ddl_case('J', 'definition: owned by the code, a task target with priority and a deadline after the fire time', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (1, NULL, uuidv7(), now(), interval '1 hour', 1, NULL, NULL, 1, 50, 1, 1, 1, '\x00', '0 * * * *', 'Europe/Istanbul', 'set')$q$);
SELECT ddl_case('J', 'definition: owned by data (its create command), a workflow target', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (2, uuidv7(), uuidv7(), now(), NULL, NULL, 3, 1, 100, NULL, 3, 2, 2, '\x00', '*/5 * * * *', 'UTC', NULL)$q$);
SELECT ddl_case('J', 'definition: owned by data with no create command', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (3, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 2, 1, '\x00', '0 * * * *', 'UTC', NULL)$q$);
SELECT ddl_case('J', 'definition: owned by the code with a create command', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (4, uuidv7(), uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'definition: a task target that names a workflow', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (5, NULL, uuidv7(), now(), NULL, 1, 3, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'C20 definition: a priority on a workflow target', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (6, NULL, uuidv7(), now(), NULL, NULL, 3, 1, 1, 50, 3, 1, 2, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'C20 definition: a deadline after the fire time on a workflow target', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (7, NULL, uuidv7(), now(), interval '1 hour', NULL, 3, 1, 1, NULL, 3, 1, 2, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'C20 definition: a deadline of 0 after the fire time', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (8, NULL, uuidv7(), now(), interval '0', 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'C20 definition: a deadline of 366 days after the fire time (365-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (9, NULL, uuidv7(), now(), interval '366 days', 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'definition: a catch-up of 0', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (10, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 0, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'definition: a catch-up of 10,001 (10,000 cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (11, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 10001, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'definition: an empty pattern', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (12, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'definition: a 65-byte zone name', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (13, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', repeat('z', 65), 'set')$q$);
SELECT ddl_case('J', 'definition: owned by the code with no schedule set', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (14, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', NULL)$q$);
SELECT ddl_case('J', 'definition: owned by data with a schedule set', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (15, uuidv7(), uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 2, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('J', 'definition: a schedule set name of 256 bytes', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (16, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', repeat('s', 256))$q$);

-- (9): the leaf width of a retention class
SELECT ddl_case('J', 'class: 1,825 days with 115-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (41, 2, 1, 1825, 115)$q$);
SELECT ddl_case('J', 'class: 1,826 days with 115-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (42, 2, 1, 1826, 115)$q$);
SELECT ddl_case('J', 'class: 3,650 days with 229-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (43, 2, 1, 3650, 229)$q$);
SELECT ddl_case('J', 'class: 3,651 days with 1-day leaves', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (44, 2, 1, 3651, 1)$q$);
SELECT ddl_case('J', 'class: 18,250 days with 1,141-day leaves (RETENTION_PERIOD_MAXIMUM; 10-day leaves)', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (45, 2, 1, 18250, 1141)$q$);
SELECT ddl_case('J', 'class: 18,251 days', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (46, 2, 1, 18251, 11)$q$);
SELECT ddl_case('J', 'class: 30 days with no leaf width', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (47, 2, 1, 31, NULL)$q$);
SELECT ddl_case('J', 'class: forever with a leaf width', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (48, 2, 2, NULL, 1)$q$);
SELECT ddl_case('J', 'class: 20,000 days (the design''s check case)', 'REFUSE perennial_retention_classes_shape_by_kind',
    $q$INSERT INTO perennial_retention_classes VALUES (49, 2, 1, 20000, 11)$q$);

-- (8): match keys of signals and of the signal members of a wait
SELECT ddl_case('J', 'signal: a match key (digest and text)', 'ACCEPT',
    regexp_replace(replace(ddl_signal53_sql('uuidv7()', '2'), 'accept_answer, buffered_count, payload)', 'accept_answer, buffered_count, payload, match_key_digest, match_key_text)'),
                   '\)$', ', md5(''key 7'')::uuid, ''key 7'')'));
SELECT ddl_case('J', 'signal: a match key digest with no text', 'REFUSE perennial_workflow_run_signals_match_key_pair',
    $q$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, match_key_digest, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, payload, match_key_text)
       VALUES (uuidv7(), uuidv7(), uuidv7(), md5('\x00')::uuid, uuidv7(), 1, now(), 1, 3, 1, '\x00', NULL)$q$);
SELECT ddl_case('J', 'signal: a 256-byte match key', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, match_key_digest, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, payload, match_key_text)
       VALUES (uuidv7(), uuidv7(), uuidv7(), md5('\x00')::uuid, uuidv7(), 1, now(), 1, 3, 1, '\x00', convert_to(repeat('k', 256), 'UTF8'))$q$);
SELECT ddl_case('J', 'signal: an empty match key', 'REFUSE perennial_workflow_run_signals_match_key_pair',
    $q$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, match_key_digest, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, payload, match_key_text)
       VALUES (uuidv7(), uuidv7(), uuidv7(), md5('\x00')::uuid, uuidv7(), 1, now(), 1, 3, 1, '\x00', '')$q$);
SELECT ddl_case('J', 'step: a wait for first with two signal members, one keyed, one with no key', 'ACCEPT',
    regexp_replace(ddl_step53_sql(13, 3, p_signals => $x$'{7,8}'$x$), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, signal_match_key_digests)\1, ARRAY[uuidv7(), NULL])'));
SELECT ddl_case('J', 'step: one key for two signal members', 'REFUSE perennial_workflow_run_steps_match_keys',
    regexp_replace(ddl_step53_sql(13, 3, p_signals => $x$'{7,8}'$x$), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, signal_match_key_digests)\1, ARRAY[uuidv7()])'));
SELECT ddl_case('J', 'step: keys with no signal members', 'REFUSE perennial_workflow_run_steps_match_keys',
    regexp_replace(ddl_step53_sql(13, 3, p_members => $x$'{3}'$x$), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, signal_match_key_digests)\1, ARRAY[uuidv7()])'));
SELECT ddl_case('J', 'step: a two-dimensional key list of the same length (the design''s CHECK let it pass)', 'REFUSE perennial_workflow_run_steps_match_keys',
    regexp_replace(ddl_step53_sql(13, 3, p_signals => $x$'{7,8}'$x$), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, signal_match_key_digests)\1, ARRAY[[uuidv7()], [uuidv7()]])'));

-- (14): output chunks of an attempt
SELECT ddl_case('J', 'output: chunk 1 of attempt 1, 1 KiB', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES ('00000000-0000-7000-8000-00000000c001', now(), 1024, 1, 1, 1, 1,
        decode(repeat('ab', 1024), 'hex'))$q$);
SELECT ddl_case('J', 'output: the same chunk twice (a repeat finds the key)', 'REFUSE perennial_task_run_output_pkey',
    $q$INSERT INTO perennial_task_run_output VALUES ('00000000-0000-7000-8000-00000000c001', now(), 1024, 1, 1, 1, 1,
        decode(repeat('ab', 1024), 'hex'))$q$);
SELECT ddl_case('J', 'output: the end marker (kind 2, no data)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES ('00000000-0000-7000-8000-00000000c001', now(), 1024, 2, 1, 1, 2, NULL)$q$);
SELECT ddl_case('J', 'output: a chunk with no data', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 0, 1, 1, 1, 1, NULL)$q$);
SELECT ddl_case('J', 'output: an end marker with data', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1, 1, 1, 1, 2, '\x01')$q$);
SELECT ddl_case('J', 'output: an empty chunk', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 0, 1, 1, 1, 1, '\x')$q$);
SELECT ddl_case('J', 'output: a stored chunk of 65,537 bytes (OUTPUT_CHUNK_BYTES_MAXIMUM and the codec header)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 65537, 1, 1, 1, 1, decode(repeat('ab', 65537), 'hex'))$q$);
SELECT ddl_case('J', 'output: a stored chunk of 65,538 bytes', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 65538, 1, 1, 1, 1, decode(repeat('ab', 65538), 'hex'))$q$);
SELECT ddl_case('J', 'output: chunk 10,001 with data (10,000 chunk cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1, 10001, 1, 1, 1, '\x01')$q$);
SELECT ddl_case('J', 'output: the end marker at 10,001', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 10000, 10001, 1, 1, 2, NULL)$q$);
SELECT ddl_case('J', 'output: number 10,002 (10,000 chunk cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 10000, 10002, 1, 1, 2, NULL)$q$);
SELECT ddl_case('J', 'output: attempt 22 (smallint max 32,767)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1, 1, 22, 1, 1, '\x01')$q$);
SELECT ddl_case('J', 'output: 16 MiB + 1 byte through this chunk (16 MiB attempt cap dropped; bigint)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 16777217, 300, 1, 1, 1, '\x01')$q$);
SELECT ddl_case('J', 'output: kind 3 (unknown)', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1, 1, 1, 1, 3, NULL)$q$);

-- (16): the fire facts of a run of origin 2; the refused-fire events; the cluster settings row
SELECT ddl_case('J', 'task run: fired by the scheduler, 0 skipped', 'ACCEPT',
    ddl_task_run53_sql(2, p_schedule => '5'));
SELECT ddl_case('J', 'task run: fired by a fire_slot command, its command, 3 skipped', 'ACCEPT',
    ddl_task_run53_sql(2, p_schedule => '5', p_fired_by => '2', p_skipped => '3', p_fire_command => 'uuidv7()'));
SELECT ddl_case('J', 'task run: fired by a command with no command', 'REFUSE perennial_task_runs_fire_by_origin',
    ddl_task_run53_sql(2, p_schedule => '5', p_fired_by => '2'));
SELECT ddl_case('J', 'task run: fired by the scheduler with a command', 'REFUSE perennial_task_runs_fire_by_origin',
    ddl_task_run53_sql(2, p_schedule => '5', p_fire_command => 'uuidv7()'));
SELECT ddl_case('J', 'task run: a fire with no fired_by', 'REFUSE perennial_task_runs_fire_by_origin',
    ddl_task_run53_sql(2, p_schedule => '5', p_fired_by => 'NULL'));
SELECT ddl_case('J', 'task run: a fire with no skipped count', 'REFUSE perennial_task_runs_fire_by_origin',
    ddl_task_run53_sql(2, p_schedule => '5', p_skipped => 'NULL'));
SELECT ddl_case('J', 'task run: a send (origin 1) with fire facts', 'REFUSE perennial_task_runs_fire_by_origin',
    ddl_task_run53_sql(1, p_fired_by => '1', p_skipped => '0'));
SELECT ddl_case('J', 'task run: a negative skipped count', 'REFUSE perennial_task_runs_fire_by_origin',
    ddl_task_run53_sql(2, p_schedule => '5', p_skipped => '-1'));
SELECT ddl_case('J', 'task run: fired_by 3 (unknown)', 'REFUSE perennial_task_runs_fire_by_origin',
    ddl_task_run53_sql(2, p_schedule => '5', p_fired_by => '3'));
SELECT ddl_case('J', 'workflow run: fired by a fire_slot command (graph target)', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '2', p_fired_by => '2', p_skipped => '0', p_fire_command => 'uuidv7()'));
SELECT ddl_case('J', 'workflow run: a start (origin 1) with fire facts', 'REFUSE perennial_workflow_runs_fire_by_origin',
    ddl_run53_sql(1, p_fired_by => '1', p_skipped => '0'));
SELECT ddl_case('J', 'refused fire: cause 2, 5 skipped before', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-06 10:00+00', now(), 1, 5, 2)$q$);
SELECT ddl_case('J', 'refused fire: a second event of one fire time (a refused fire time never fires again)', 'REFUSE perennial_schedule_fire_refusals_pkey',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-06 10:00+00', now(), 1, 0, 1)$q$);
SELECT ddl_case('J', 'refused fire: cause 9 (unknown; 8 is TARGET_IS_NOT_A_QUEUED_TASK)', 'REFUSE perennial_schedule_fire_refusals_shape',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-06 11:00+00', now(), 1, 0, 9)$q$);
SELECT ddl_case('J', 'refused fire: a negative skipped count', 'REFUSE perennial_schedule_fire_refusals_shape',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-06 12:00+00', now(), 1, -1, 1)$q$);
SELECT ddl_case('J', 'cluster settings: no batches_at_once', 'REFUSE not_null:batches_at_once',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 7, NULL, 30, 30, 30, NULL, gen_random_uuid())$q$);

-- Part K of the DDL check of the CHECKs that
-- adds or changes,
-- each condition with at least one row that passes and one that fails. Inserted by before the
-- summary of ddl_check_v56.sql; the helpers k_* name the NOT NULL columns of their table and the columns that a case
-- sets.

-- A workflow run of version 2 (a durable function) or of a graph (form 1) in a given state, with the facts that its
-- state needs; p_window: end_window_ends_at; p_pending: pending_version_id.
CREATE FUNCTION k_run(p_state int, p_form int DEFAULT 2, p_window text DEFAULT 'NULL', p_pending text DEFAULT 'NULL',
                      p_quarantine text DEFAULT NULL, p_pause text DEFAULT NULL, p_ending boolean DEFAULT NULL,
                      p_key text DEFAULT 'NULL') RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, started_at, due_at, workflow_version_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, retention_class_id, input, ended_at, ended_xact_id, ending_started_at, ending_task_policy, intended_end, pause_reason, pause_event_seq, quarantine_reason, quarantine_detail, quarantine_event_seq, quarantined_at, end_window_ends_at, pending_version_id, key_digest, key_text, state_change_seq, ending_cause, run_trace_id, run_span_id)
    SELECT u, u, u, now(), now(), 2, 0, 0, 1, %s, %s, %s, %s, 0, 1, 0, 0, %s, %s, 1, 3, '\x00', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1, %s, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$f$, CASE WHEN p_form = 2 THEN '1' ELSE 'NULL' END, CASE WHEN p_form = 2 THEN '0' ELSE 'NULL' END, p_state, p_form, CASE WHEN q = '4' THEN '2' ELSE '1' END, CASE WHEN p_form = 1 THEN '2' ELSE 'NULL' END, CASE WHEN p_state BETWEEN 7 AND 10 THEN 'now()' ELSE 'NULL' END, CASE WHEN p_state BETWEEN 7 AND 10 THEN '1' ELSE 'NULL' END, CASE WHEN e THEN 'now()' ELSE 'NULL' END, CASE WHEN e THEN '2' ELSE 'NULL' END, CASE WHEN p_state IN (4, 5) THEN '9' ELSE 'NULL' END, pz, CASE WHEN pz <> 'NULL' THEN '1' ELSE 'NULL' END, q, CASE WHEN q <> 'NULL' THEN '''\x00''' ELSE 'NULL' END, CASE WHEN q <> 'NULL' THEN '1' ELSE 'NULL' END, CASE WHEN q <> 'NULL' THEN 'now()' ELSE 'NULL' END, p_window, p_pending, CASE WHEN p_key <> 'NULL' THEN 'uuidv7()' ELSE 'NULL' END, p_key, CASE WHEN e THEN CASE WHEN p_state IN (4, 5, 9) THEN '10' WHEN p_state = 10 THEN '13' ELSE '8' END ELSE 'NULL' END)
FROM (SELECT coalesce(p_quarantine, CASE WHEN p_state = 3 THEN '1' WHEN p_state IN (5, 6) THEN '4' ELSE 'NULL' END) AS q,
             coalesce(p_pause, CASE WHEN p_state IN (2, 6) THEN '1' ELSE 'NULL' END) AS pz,
             coalesce(p_ending, p_state IN (4, 5)) AS e) f
$$;

-- A durable step of a given kind and state (segment 1, step_seq 60), with extra columns and values.
CREATE FUNCTION k_step(p_kind int, p_state int, p_cols text DEFAULT '', p_vals text DEFAULT '') RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_steps (workflow_run_id, span_id, wake_up_span_id, step_seq, kind, state, retention_class_id, segment,
    started_at, ended_at, ended_rank%s) VALUES (uuidv7(), perennial_mint_span_id(), perennial_mint_span_id(), 60, %s, %s, 3, 1, %s, %s, %s%s)$f$,
    CASE WHEN p_cols = '' THEN '' ELSE ', ' || p_cols END
        || CASE WHEN p_state = 5 THEN ', outcome_error_code_id, envelope'
                WHEN p_state = 4 AND NOT p_kind IN (5, 15, 17) AND p_cols !~ 'envelope|outcome_signal_seq'
                     AND NOT (p_kind IN (1, 2, 3) AND p_cols ~ 'task_run_id') THEN ', envelope' ELSE '' END, p_kind, p_state,
    CASE WHEN p_state >= 3 THEN 'now()' ELSE 'NULL' END, CASE WHEN p_state >= 4 THEN 'now()' ELSE 'NULL' END,
    CASE WHEN p_state >= 4 THEN '1' ELSE 'NULL' END, CASE WHEN p_vals = '' THEN '' ELSE ', ' || p_vals END
        || CASE WHEN p_state = 5 THEN $x$, 19, '\x03'::bytea$x$
                WHEN p_state = 4 AND NOT p_kind IN (5, 15, 17) AND p_cols !~ 'envelope|outcome_signal_seq'
                     AND NOT (p_kind IN (1, 2, 3) AND p_cols ~ 'task_run_id') THEN $x$, '\x03'::bytea$x$ ELSE '' END)
$$;

-- A plain task run (origin 1, queued), with extra columns and values.
CREATE FUNCTION k_task_run(p_cols text DEFAULT '', p_vals text DEFAULT '') RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input%s)
    VALUES (uuidv7(), uuidv7(), now(), now(), 1, 1, 1, 50, 3, 1, 1, 1, '\x00'%s)$f$, CASE WHEN p_cols = '' THEN '' ELSE ', ' || p_cols END, CASE WHEN p_vals = '' THEN '' ELSE ', ' || p_vals END)
$$;

-- A key. (key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind); a
-- case with two different windows names the removed column refuses_others_for, so it shows the removal.
CREATE FUNCTION k_key(p_expires text, p_replays text, p_refuses text, p_state int, p_end text) RETURNS text
LANGUAGE sql AS $$
SELECT CASE WHEN p_replays = p_refuses
    THEN format($f$INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep,
                    subject_kind, state, end_kind) VALUES (uuidv7(), uuidv7(), uuidv7(), %s, %s, 1, %s, %s)$f$,
                p_expires, p_replays, p_state, p_end)
    ELSE format($f$INSERT INTO perennial_idempotency_keys (refuses_others_for) VALUES (%s)$f$, p_refuses) END
$$;

-- A change waiter and a change notice.
CREATE FUNCTION k_waiter(p_target_kind int, p_fact int, p_value int, p_state text, p_step text) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id,
    seen_state_change_seq, seen_publish_count, waiter_retention_class_id, target_kind, fact_kind)
    VALUES (uuidv7(), uuidv7(), 4, %s, %s, %s, 3, %s, %s)$f$, p_value, p_state, p_step, p_target_kind, p_fact)
$$;
CREATE FUNCTION k_notice(p_target_kind int, p_fact int, p_value int) RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    VALUES (uuidv7(), now(), %s, %s, %s)$f$, p_value, p_target_kind, p_fact)
$$;

-- An operator command (command_id, subject_id, issued_by_run_id, applied_at, subject_number, issued_by_step_seq, kind,
-- answer, answer_detail, operator_reason).
CREATE FUNCTION k_command(p_subject text, p_issuer text, p_number text, p_step text, p_kind int, p_answer int)
RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_operator_commands VALUES (uuidv7(), %s, %s, now(), %s, %s, %s, %s, NULL, 'reason')$f$,
    p_subject, p_issuer, p_number, p_step, p_kind, p_answer)
$$;

-- An inbox item (workflow_run_id, seq, other_run_id, signal_seq, step_seq, kind, outcome_kind, command, fact_kind,
-- ending_task_policy).
CREATE FUNCTION k_inbox(p_other text, p_signal text, p_kind int, p_command text, p_fact text) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, %s, %s, NULL, %s, NULL, %s, %s, NULL)$f$,
    p_other, p_signal, p_kind, p_command, p_fact)
$$;

-- (7): quarantine reason 16 (SENT_RUN_NOT_IN_SENT_DEFINITIONS), state 3 only; the side row and the event
SELECT ddl_case('K', 'run: quarantined, reason 16 (a recorded send outside sent_definitions)', 'ACCEPT', k_run(3, p_quarantine => '16'));
SELECT ddl_case('K', 'run: quarantined while ending, reason 16 (state 3 only)', 'REFUSE perennial_workflow_runs_quarantine_by_state', k_run(5, p_quarantine => '16'));
SELECT ddl_case('K', 'run: quarantined while paused, reason 16 (state 3 only)', 'REFUSE perennial_workflow_runs_quarantine_by_state', k_run(6, p_quarantine => '16'));
SELECT ddl_case('K', 'quarantine row: reason 16', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:01+00', 1, 1, 16, 3)$q$);
SELECT ddl_case('K', 'quarantine row: reason 0', 'REFUSE perennial_workflow_run_quarantines_reason_known',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:01+00', 1, 1, 0, 3)$q$);
SELECT ddl_case('K', 'event: a quarantine with reason 16', 'ACCEPT', ddl_event53_sql(2, '16'));

-- quarantine reason 17 (DATABASE_STATEMENT_REFUSED) stops an active, a paused and an ending run, and leaves the run on
-- its declared route; the side row and the event
SELECT ddl_case('K', 'run: quarantined, reason 17 (DATABASE_STATEMENT_REFUSED)', 'ACCEPT', k_run(3, p_quarantine => '17'));
SELECT ddl_case('K', 'run: quarantined while ending, reason 17', 'ACCEPT', k_run(5, p_quarantine => '17'));
SELECT ddl_case('K', 'run: quarantined while paused, reason 17', 'ACCEPT', k_run(6, p_quarantine => '17'));
SELECT ddl_case('K', 'run: paused with reason 17', 'REFUSE perennial_workflow_runs_quarantine_by_state', k_run(2, p_quarantine => '17'));
SELECT ddl_case('K', 'quarantine row: reason 17', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:01+00', 1, 1, 17, 3)$q$);
SELECT ddl_case('K', 'event: a quarantine with reason 17', 'ACCEPT', ddl_event53_sql(2, '17'));
SELECT ddl_case('K', 'wait edge: kind 2 for an entry of observed_definitions (the table is unchanged)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (2, 1, 2, 1, NULL)$q$);

-- (8): a wait that names a signal or another run has its until; a wait of work members needs none
SELECT ddl_case('K', 'step: a wait for first on a signal with no until', 'REFUSE perennial_workflow_run_steps_outside_wait_bounded',
    k_step(13, 3, 'signal_name_ids', $x$'{7}'$x$));
SELECT ddl_case('K', 'step: a wait for first on a signal with its until', 'ACCEPT',
    k_step(13, 3, 'signal_name_ids, due_at', $x$'{7}', now() + interval '1 hour'$x$));
SELECT ddl_case('K', 'step: a wait for first on the end request signal (the reserved name) with no until', 'REFUSE perennial_workflow_run_steps_outside_wait_bounded',
    k_step(13, 3, 'signal_name_ids', $x$'{901}'$x$));
SELECT ddl_case('K', 'step: a wait for first on another run with no until', 'REFUSE perennial_workflow_run_steps_outside_wait_bounded',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids', $x$ARRAY[uuidv7()], '{1}', '{0}'$x$));
SELECT ddl_case('K', 'step: a wait for first on another run with its until', 'ACCEPT',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '{1}', '{0}', now()$x$));
SELECT ddl_case('K', 'step: a wait for all of work members with no until (a kind 1 edge)', 'ACCEPT',
    k_step(14, 3, 'wait_member_step_seqs, remaining_members', $x$'{3,4}', 2$x$));
SELECT ddl_case('K', 'step: a wait for all with an early signal member and no until', 'REFUSE perennial_workflow_run_steps_outside_wait_bounded',
    k_step(14, 3, 'wait_member_step_seqs, remaining_members, signal_name_ids', $x$'{3}', 1, '{7}'$x$));
SELECT ddl_case('K', 'step: a wait for first of work members with no until', 'ACCEPT',
    k_step(13, 3, 'wait_member_step_seqs', $x$'{3}'$x$));

-- (24): the other-run members of a wait (change_members) and the restated wait shape
SELECT ddl_case('K', 'step: a wait for first of other-run members only', 'ACCEPT',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7(), uuidv7()], '{2,3}', '{0,5}', now()$x$));
SELECT ddl_case('K', 'step: a wait for all of other-run members only', 'ACCEPT',
    k_step(14, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at, remaining_members', $x$ARRAY[uuidv7(), uuidv7()], '{1,1}', '{0,0}', now(), 2$x$));
SELECT ddl_case('K', 'step: a wait for all that counts more members than it has', 'REFUSE perennial_workflow_run_steps_wait_shape',
    k_step(14, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at, wait_member_step_seqs, remaining_members', $x$ARRAY[uuidv7()], '{1}', '{0}', now(), '{3}', 3$x$));
SELECT ddl_case('K', 'step: a wait for all that counts its work and other-run members', 'ACCEPT',
    k_step(14, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at, wait_member_step_seqs, remaining_members', $x$ARRAY[uuidv7()], '{1}', '{0}', now(), '{3}', 2$x$));
SELECT ddl_case('K', 'step: a wait for all with no work and no other-run member', 'REFUSE perennial_workflow_run_steps_wait_shape',
    k_step(14, 3, 'signal_name_ids, due_at, remaining_members', $x$'{7}', now(), 0$x$));
SELECT ddl_case('K', 'step: a wait for first with no member at all', 'REFUSE perennial_workflow_run_steps_wait_shape',
    k_step(13, 3));
SELECT ddl_case('K', 'step: stop steps with an other-run member', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(15, 3, 'wait_member_step_seqs, remaining_members, change_target_ids, change_fact_kinds, change_value_name_ids', $x$'{3}', 1, ARRAY[uuidv7()], '{1}', '{0}'$x$));
SELECT ddl_case('K', 'step: other-run targets with no fact list', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '{0}', now()$x$));
SELECT ddl_case('K', 'step: other-run targets with no value name list', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, due_at', $x$ARRAY[uuidv7()], '{1}', now()$x$));
SELECT ddl_case('K', 'step: a fact list shorter than the targets', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7(), uuidv7()], '{1}', '{0,0}', now()$x$));
SELECT ddl_case('K', 'step: a value name list longer than the targets', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '{1}', '{0,0}', now()$x$));
SELECT ddl_case('K', 'step: fact 4 (unknown)', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '{4}', '{0}', now()$x$));
SELECT ddl_case('K', 'step: a NULL fact', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], ARRAY[NULL]::smallint[], '{0}', now()$x$));
SELECT ddl_case('K', 'step: a negative value name', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '{3}', '{-1}', now()$x$));
SELECT ddl_case('K', 'step: a NULL value name', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '{3}', ARRAY[NULL]::integer[], now()$x$));
SELECT ddl_case('K', 'step: a two-dimensional target list', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[[uuidv7()]], '{1}', '{0}', now()$x$));
SELECT ddl_case('K', 'step: a fact list that starts at index 0', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '[0:0]={1}', '{0}', now()$x$));
SELECT ddl_case('K', 'step: 10,001 other-run members (WAIT_MEMBER_MAXIMUM)', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at',
           $x$(SELECT array_agg(uuidv7()) FROM generate_series(1, 10001)), (SELECT array_agg(1::smallint) FROM generate_series(1, 10001)), (SELECT array_agg(0) FROM generate_series(1, 10001)), now()$x$));
SELECT ddl_case('K', 'step: other-run members on a sleep', 'REFUSE perennial_workflow_run_steps_change_members',
    k_step(5, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at', $x$ARRAY[uuidv7()], '{1}', '{0}', now()$x$));
SELECT ddl_case('K', 'step: the column end_wait_target_ids is gone', 'REFUSE undefined_column:end_wait_target_ids',
    $q$INSERT INTO perennial_workflow_run_steps (end_wait_target_ids) VALUES (ARRAY[uuidv7()])$q$);

-- (16): change waiters and change notices
SELECT ddl_case('K', 'waiter: fact 1 (end) of a task run', 'ACCEPT', k_waiter(1, 1, 0, 'NULL', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 1 of a workflow run', 'ACCEPT', k_waiter(2, 1, 0, 'NULL', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 1 with a value name', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(2, 1, 5, 'NULL', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 1 with a state token', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(2, 1, 0, '1', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 2 (state) of a workflow run, token active', 'ACCEPT', k_waiter(2, 2, 0, '1', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 2 of a task run (a task run target takes only the end)', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(1, 2, 0, '1', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 2 with no token', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(2, 2, 0, 'NULL', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 2 with token 0 (a state change count starts at 1)', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(2, 2, 0, '0', 'NULL'));
SELECT ddl_case('K', 'waiter: fact 3 (one published value), token step 0 (none seen)', 'ACCEPT', k_waiter(2, 3, 5, 'NULL', '0'));
SELECT ddl_case('K', 'waiter: fact 3 with no value name', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(2, 3, 0, 'NULL', '0'));
SELECT ddl_case('K', 'waiter: fact 3 of a task run, token count 0 (none seen)', 'ACCEPT', k_waiter(1, 3, 5, 'NULL', '0'));
SELECT ddl_case('K', 'waiter: fact 3 with a negative token', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(2, 3, 5, 'NULL', '-1'));
SELECT ddl_case('K', 'waiter: fact 4 (unknown)', 'REFUSE perennial_run_change_waiters_fact_shape', k_waiter(2, 4, 0, 'NULL', 'NULL'));
SELECT ddl_case('K', 'notice: fact 3 with its value name', 'ACCEPT', k_notice(2, 3, 5));
SELECT ddl_case('K', 'notice: fact 2 of a task run', 'REFUSE perennial_run_change_notices_fact', k_notice(1, 2, 0));
SELECT ddl_case('K', 'notice: fact 1 with a value name', 'REFUSE perennial_run_change_notices_fact', k_notice(2, 1, 5));

-- (9): the inbox
SELECT ddl_case('K', 'inbox: kind 5 with fact 2', 'ACCEPT', k_inbox('uuidv7()', 'NULL', 5, 'NULL', '2'));
SELECT ddl_case('K', 'inbox: kind 5 with no fact', 'REFUSE perennial_workflow_run_inbox_shape_by_kind', k_inbox('uuidv7()', 'NULL', 5, 'NULL', 'NULL'));
SELECT ddl_case('K', 'inbox: kind 5 with fact 4 (unknown)', 'REFUSE perennial_workflow_run_inbox_shape_by_kind', k_inbox('uuidv7()', 'NULL', 5, 'NULL', '4'));
SELECT ddl_case('K', 'inbox: a signal item with a fact', 'REFUSE perennial_workflow_run_inbox_shape_by_kind', k_inbox('NULL', '3', 2, 'NULL', '1'));
SELECT ddl_case('K', 'inbox: a reply item (kind 6) with a fact', 'REFUSE perennial_workflow_run_inbox_shape_by_kind', k_inbox('uuidv7()', '3', 6, 'NULL', '1'));
SELECT ddl_case('K', 'inbox: command 12 (version move pending)', 'ACCEPT', k_inbox('NULL', 'NULL', 4, '6', 'NULL'));
SELECT ddl_case('K', 'inbox: command 12 with a fact', 'REFUSE perennial_workflow_run_inbox_shape_by_kind', k_inbox('NULL', 'NULL', 4, '6', '1'));
SELECT ddl_case('K', 'inbox: command 11 (end requested) is retired #2', 'REFUSE perennial_workflow_run_inbox_shape_by_kind', k_inbox('NULL', 'NULL', 4, '11', 'NULL'));
SELECT ddl_case('K', 'inbox: the end request arrives as a signal item (kind 2)', 'ACCEPT', k_inbox('NULL', '9', 2, 'NULL', 'NULL'));

-- , (14): the events
SELECT ddl_case('K', 'event: cause 23 (the run deadline while the due wake-up waited on a paused queue)', 'ACCEPT', ddl_event53_sql(1, '17'));
SELECT ddl_case('K', 'event: cause 24 (ending by a run''s cancel)', 'ACCEPT', ddl_event53_sql(1, '16'));
SELECT ddl_case('K', 'event: cause 25 (ending by a run''s fail)', 'ACCEPT', ddl_event53_sql(1, '15'));
SELECT ddl_case('K', 'event: cause 26 (paused by a run)', 'ACCEPT', ddl_event53_sql(1, '14'));
SELECT ddl_case('K', 'event: cause 27 (resumed by a run)', 'ACCEPT', ddl_event53_sql(1, '12'));
SELECT ddl_case('K', 'event: cause 28 (unblocked by a run)', 'ACCEPT', ddl_event53_sql(1, '6'));
SELECT ddl_case('K', 'event: cause 29 (unknown)', 'REFUSE perennial_workflow_run_events_code_by_kind', ddl_event53_sql(1, '29'));
SELECT ddl_case('K', 'event: reason 32767 (unknown)', 'REFUSE perennial_workflow_run_events_code_by_kind', ddl_event53_sql(2, '32767'));
SELECT ddl_case('K', 'event: kind 12 (version moved)', 'ACCEPT', ddl_event53_sql(9, 'NULL'));
SELECT ddl_case('K', 'event: kind 13 (version move refused, difference kind 3: the run entered ending)', 'ACCEPT', ddl_event53_sql(8, '3'));
SELECT ddl_case('K', 'event: kind 8 (end requested) is retired #2', 'REFUSE perennial_workflow_run_events_kind_known', ddl_event53_sql(13, 'NULL'));
SELECT ddl_case('K', 'event: kind 9 stays retired', 'REFUSE perennial_workflow_run_events_kind_known', ddl_event53_sql(12, 'NULL'));
SELECT ddl_case('K', 'event: kind 14', 'REFUSE perennial_workflow_run_events_kind_known', ddl_event53_sql(14, 'NULL'));
SELECT ddl_case('K', 'event: kind 33', 'REFUSE perennial_workflow_run_events_kind_known', ddl_event53_sql(33, 'NULL'));

-- (12): the pending version move of a durable function run
SELECT ddl_case('K', 'run: active with a pending move', 'ACCEPT', k_run(1, p_pending => '3'));
SELECT ddl_case('K', 'run: paused with a pending move', 'ACCEPT', k_run(2, p_pending => '3'));
SELECT ddl_case('K', 'run: quarantined with a pending move (the design''s form refused it)', 'ACCEPT', k_run(3, p_pending => '3'));
SELECT ddl_case('K', 'run: quarantined while paused with a pending move', 'ACCEPT', k_run(6, p_pending => '3'));
SELECT ddl_case('K', 'run: ending with a pending move (the move to ending clears it)', 'REFUSE perennial_workflow_runs_pending_move', k_run(4, p_pending => '3'));
SELECT ddl_case('K', 'run: quarantined while ending with a pending move', 'REFUSE perennial_workflow_runs_pending_move', k_run(5, p_pending => '3'));
SELECT ddl_case('K', 'run: completed with a pending move (every end clears it)', 'REFUSE perennial_workflow_runs_pending_move', k_run(7, p_pending => '3'));
SELECT ddl_case('K', 'run: cancelled with a pending move', 'REFUSE perennial_workflow_runs_pending_move', k_run(9, p_pending => '3', p_ending => true));
SELECT ddl_case('K', 'run: a pending move to its own version', 'REFUSE perennial_workflow_runs_pending_move', k_run(1, p_pending => '2'));
SELECT ddl_case('K', 'run: a graph with a pending move (a started graph does not change)', 'REFUSE perennial_workflow_runs_pending_move', k_run(1, p_form => 1, p_pending => '3'));
SELECT ddl_case('K', 'operator command: kind 23 (version move), answer 1, a run subject', 'ACCEPT', k_command('uuidv7()', 'NULL', 'NULL', 'NULL', 6, 1));
SELECT ddl_case('K', 'operator command: kind 23 with answer 3', 'REFUSE perennial_operator_commands_answer_by_kind', k_command('uuidv7()', 'NULL', 'NULL', 'NULL', 6, 3));

-- (6): the end window of both forms; the cancelled end of a run
SELECT ddl_case('K', 'run: a graph run with an end window #2', 'REFUSE perennial_workflow_runs_end_window_shape', k_run(1, p_form => 1, p_window => $x$now() + interval '1 hour'$x$));
SELECT ddl_case('K', 'run: cancelled with no ending and an end window (the code chose the cancel)', 'ACCEPT', k_run(9, p_window => 'now()'));
SELECT ddl_case('K', 'run: cancelled with no ending and no end window', 'REFUSE perennial_workflow_runs_end_window_shape', k_run(9));
SELECT ddl_case('K', 'run: cancelled after an ending, no end window', 'ACCEPT', k_run(9, p_ending => true));
SELECT ddl_case('K', 'run: the column end_request_event_seq is gone', 'REFUSE undefined_column:end_request_event_seq',
    $q$INSERT INTO perennial_workflow_runs (end_request_event_seq) VALUES (1)$q$);
SELECT ddl_case('K', 'signal name: the reserved name of the end request, buffer 1', 'ACCEPT',
    $q$INSERT INTO perennial_signal_names VALUES (901, 2, 1, 1, 'perennial.end_request')$q$);

-- (11): a pause, a cancel and the stop of a running task run by a run
SELECT ddl_case('K', 'run: paused by a run (pause reason 4)', 'ACCEPT', k_run(2, p_pause => '2'));
SELECT ddl_case('K', 'run: quarantined while paused, paused by a run', 'ACCEPT', k_run(6, p_pause => '2'));
SELECT ddl_case('K', 'entry: a running attempt stopped by a run (stop_cause 7), origin 1', 'ACCEPT', ddl_stop_entry_sql(1, 5, '7', 'now()', 1));
SELECT ddl_case('K', 'entry: stopped by a run, origin 7 (sent by a durable function)', 'ACCEPT', ddl_stop_entry_sql(1, 5, '7', 'now()', 7));
SELECT ddl_case('K', 'entry: a step (origin 4) stopped by a run (a step is commanded through its run)', 'REFUSE perennial_attempt_queue_stop_by_state', ddl_stop_entry_sql(1, 5, '7', 'now()', 4));
SELECT ddl_case('K', 'entry: stop cause 8 (unknown)', 'REFUSE perennial_attempt_queue_stop_by_state', ddl_stop_entry_sql(1, 5, '8', 'now()', 1));
SELECT ddl_case('K', 'end: cancelled by a run (ended_by 7), no attempt', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 32, NULL, 1, NULL, NULL, NULL, NULL, 3, 7, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('K', 'end: ended_by 7 with outcome failed (a stopper''s end is cancelled)', 'REFUSE perennial_task_run_ends_stop_ends_cancelled',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 32, NULL, 1, NULL, NULL, NULL, NULL, 2, 7, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('K', 'end: a body stopped at the stop request of a run (seat end 20, ended_by 7)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 32, NULL, 1, 1, 1, 20, NULL, 3, 7, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('K', 'end: seat end 20 with ended_by 1 (only a stopper)', 'REFUSE perennial_task_run_ends_stop_ends_cancelled',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 32, NULL, 1, 1, 1, 20, NULL, 3, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('K', 'end: ended_by 11 (unknown)', 'REFUSE perennial_task_run_ends_ended_by_known', $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 32, NULL, 1, NULL, NULL, NULL, NULL, 3, 11, 1, 1, NULL, NULL, NULL)$q$);

-- (12): the recorded command step (kind 24) and the issuer of an operator command row
SELECT ddl_case('K', 'step: a recorded cancel of a task run (kind 24, completed)', 'ACCEPT', k_step(7, 4, 'task_run_id', 'uuidv7()'));
SELECT ddl_case('K', 'step: a recorded pause of a workflow run (kind 24, completed)', 'ACCEPT', k_step(7, 4, 'target_workflow_run_id', 'uuidv7()'));
SELECT ddl_case('K', 'step: a recorded command refused (kind 24, failed)', 'ACCEPT', k_step(7, 5, 'target_workflow_run_id', 'uuidv7()'));
SELECT ddl_case('K', 'step: a recorded command with no target', 'REFUSE perennial_workflow_run_steps_reach_record_shape', k_step(7, 4));
SELECT ddl_case('K', 'step: a recorded command with two targets', 'REFUSE perennial_workflow_run_steps_reach_record_shape', k_step(7, 4, 'task_run_id, target_workflow_run_id', 'uuidv7(), uuidv7()'));
SELECT ddl_case('K', 'step: a recorded command left started (both shape CHECKs refuse it; reach_record_shape is checked first)', 'REFUSE perennial_workflow_run_steps_reach_record_shape', k_step(7, 3, 'target_workflow_run_id', 'uuidv7()'));
SELECT ddl_case('K', 'step: a recorded command (kind 7; kind 24) in a graph (no segment)', 'REFUSE perennial_workflow_run_steps_durable_wait_kinds', replace(k_step(7, 4, 'target_workflow_run_id', 'uuidv7()'), 'VALUES (uuidv7(), perennial_mint_span_id(), perennial_mint_span_id(), 60, 7, 4, 3, 1,', 'VALUES (uuidv7(), perennial_mint_span_id(), perennial_mint_span_id(), 60, 7, 4, 3, NULL,'));
SELECT ddl_case('K', 'operator command: a recorded cancel of a workflow run (issuer run and step)', 'ACCEPT', k_command('uuidv7()', 'uuidv7()', 'NULL', '7', 5, 1));
SELECT ddl_case('K', 'operator command: a task body''s cancel of a task run (issuer task run, no step)', 'ACCEPT', k_command('uuidv7()', 'uuidv7()', 'NULL', 'NULL', 9, 2));
SELECT ddl_case('K', 'operator command: a step with no issuing run', 'REFUSE perennial_operator_commands_issuer', k_command('uuidv7()', 'NULL', 'NULL', '7', 5, 1));
SELECT ddl_case('K', 'operator command: a run issues a worker drain (not a command from a run)', 'REFUSE perennial_operator_commands_issuer', k_command('NULL', 'uuidv7()', '7', 'NULL', 13, 1));
SELECT ddl_case('K', 'operator command: a run issues a version move (kind 23)', 'ACCEPT', k_command('uuidv7()', 'uuidv7()', 'NULL', '9', 6, 1));

-- (4): refused-fire cause 5, the request digest of a schedule definition
SELECT ddl_case('K', 'refused fire: cause 5 (the fire time is held by another run)', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-06 12:00+00', now(), 1, 0, 5)$q$);
SELECT ddl_case('K', 'refused fire: cause 9 (unknown)', 'REFUSE perennial_schedule_fire_refusals_shape',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-06 13:00+00', now(), 1, 0, 9)$q$);
SELECT ddl_case('K', 'schedule definition: with its request digest', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (40, NULL, uuidv7(), now(), NULL, 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('K', 'schedule definition: no request digest', 'REFUSE not_null:request_digest',
    $q$INSERT INTO perennial_schedule_definitions VALUES (41, NULL, NULL, now(), NULL, 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);

-- (14): two windows after the end, the end kind, the replay of a moved key
SELECT ddl_case('K', 'key: open, replays for 7 days, refuses others for 0 (accept a new request at once) (removed: the two key windows; one window keep)', 'REFUSE undefined_column:refuses_others_for', k_key('NULL', $x$interval '7 days'$x$, $x$interval '0'$x$, 1, 'NULL'));
SELECT ddl_case('K', 'key: ended completed, both windows, its expiry (removed: the two key windows; one window keep)', 'REFUSE undefined_column:refuses_others_for', k_key('now()', $x$interval '1 day'$x$, $x$interval '2 days'$x$, 2, '1'));
SELECT ddl_case('K', 'key: ended expired (end kind 4)', 'ACCEPT', k_key('now()', $x$interval '1 day'$x$, $x$interval '1 day'$x$, 2, '4'));
SELECT ddl_case('K', 'key: refuses others for 31 days (removed: the two key windows; one window keep)', 'REFUSE undefined_column:refuses_others_for', k_key('NULL', $x$interval '1 day'$x$, $x$interval '31 days'$x$, 1, 'NULL'));
SELECT ddl_case('K', 'key: replays for 30 days and 1 microsecond (removed: the two key windows; one window keep)', 'REFUSE undefined_column:refuses_others_for', k_key('NULL', $x$interval '30 days 0.000001 second'$x$, $x$interval '1 day'$x$, 1, 'NULL'));
SELECT ddl_case('K', 'key: a negative refuse window (removed: the two key windows; one window keep)', 'REFUSE undefined_column:refuses_others_for', k_key('NULL', $x$interval '1 day'$x$, $x$interval '-1 second'$x$, 1, 'NULL'));
SELECT ddl_case('K', 'key: no refuse window (removed: the two key windows; one window keep)', 'REFUSE undefined_column:refuses_others_for', k_key('NULL', $x$interval '1 day'$x$, 'NULL', 1, 'NULL'));
SELECT ddl_case('K', 'key: ended with no end kind', 'REFUSE perennial_idempotency_keys_end_by_state', k_key('now()', $x$interval '1 day'$x$, $x$interval '1 day'$x$, 2, 'NULL'));
SELECT ddl_case('K', 'key: open with an end kind', 'REFUSE perennial_idempotency_keys_end_by_state', k_key('NULL', $x$interval '1 day'$x$, $x$interval '1 day'$x$, 1, '1'));
SELECT ddl_case('K', 'key: end kind 5 (unknown)', 'REFUSE perennial_idempotency_keys_end_by_state', k_key('now()', $x$interval '1 day'$x$, $x$interval '1 day'$x$, 2, '5'));
SELECT ddl_case('K', 'key: the column reserve_for is gone', 'REFUSE undefined_column:reserve_for',
    $q$INSERT INTO perennial_idempotency_keys (reserve_for) VALUES (interval '1 day')$q$);
SELECT ddl_case('K', 'key replay: the replay of a moved key (removed: the key replays)', 'REFUSE undefined_table:perennial_idempotency_key_replays',
    $q$INSERT INTO perennial_idempotency_key_replays VALUES (uuidv7(), uuidv7(), uuidv7(), now() + interval '6 days', 1, 1)$q$);
SELECT ddl_case('K', 'key replay: end kind 0 (removed: the key replays)', 'REFUSE undefined_table:perennial_idempotency_key_replays',
    $q$INSERT INTO perennial_idempotency_key_replays VALUES (uuidv7(), uuidv7(), uuidv7(), now(), 1, 0)$q$);
SELECT ddl_case('K', 'key replay: subject kind 3 (removed: the key replays)', 'REFUSE undefined_table:perennial_idempotency_key_replays',
    $q$INSERT INTO perennial_idempotency_key_replays VALUES (uuidv7(), uuidv7(), uuidv7(), now(), 3, 1)$q$);

-- (5): the scope of a task run deadline
SELECT ddl_case('K', 'task run: a deadline before the first attempt (scope 1)', 'ACCEPT', k_task_run('deadline, deadline_scope', $x$now() + interval '1 hour', 1$x$));
SELECT ddl_case('K', 'task run: a deadline before every attempt (scope 2, the released deadline)', 'ACCEPT', k_task_run('deadline, deadline_scope', $x$now() + interval '1 hour', 2$x$));
SELECT ddl_case('K', 'task run: a deadline with no scope', 'REFUSE perennial_task_runs_deadline_scope', k_task_run('deadline', $x$now() + interval '1 hour'$x$));
SELECT ddl_case('K', 'task run: a scope with no deadline', 'REFUSE perennial_task_runs_deadline_scope', k_task_run('deadline_scope', '1'));
SELECT ddl_case('K', 'task run: scope 3 (unknown)', 'REFUSE perennial_task_runs_deadline_scope', k_task_run('deadline, deadline_scope', $x$now() + interval '1 hour', 3$x$));

-- (9): key texts and match key texts are the codec's stored bytes, 1 to 1,024 bytes
SELECT ddl_case('K', 'task run: a key text of 1,024 stored bytes', 'ACCEPT', k_task_run('key_digest, key_text', $x$uuidv7(), decode(repeat('ab', 1024), 'hex')$x$));
SELECT ddl_case('K', 'task run: a key text of 1,025 stored bytes', 'REFUSE perennial_task_runs_key_text_pair', k_task_run('key_digest, key_text', $x$uuidv7(), decode(repeat('ab', 1025), 'hex')$x$));
SELECT ddl_case('K', 'task run: a key text with a NUL byte (codec bytes, so bytea)', 'ACCEPT', k_task_run('key_digest, key_text', $x$uuidv7(), '\x01004b'::bytea$x$));
SELECT ddl_case('K', 'run: a key text of 1,024 stored bytes', 'ACCEPT', k_run(1, p_key => $x$decode(repeat('ab', 1024), 'hex')$x$));
SELECT ddl_case('K', 'run: a key text of 1,025 stored bytes', 'REFUSE perennial_workflow_runs_key_text_pair', k_run(1, p_key => $x$decode(repeat('ab', 1025), 'hex')$x$));
SELECT ddl_case('K', 'run: an empty key text', 'REFUSE perennial_workflow_runs_key_text_pair', k_run(1, p_key => $x$''::bytea$x$));
SELECT ddl_case('K', 'signal: a match key of 1,024 stored bytes', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, match_key_digest, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, payload, match_key_text)
       VALUES (uuidv7(), uuidv7(), uuidv7(), uuidv7(), uuidv7(), 1, now(), 1, 3, 1, '\x00', decode(repeat('ab', 1024), 'hex'))$q$);
SELECT ddl_case('K', 'signal: a match key of 1,025 stored bytes', 'REFUSE perennial_workflow_run_signals_match_key_pair',
    $q$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, match_key_digest, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, payload, match_key_text)
       VALUES (uuidv7(), uuidv7(), uuidv7(), uuidv7(), uuidv7(), 1, now(), 1, 3, 1, '\x00', decode(repeat('ab', 1025), 'hex'))$q$);
SELECT ddl_case('K', 'column type: key_text and match_key_text are bytea', 'ACCEPT',
    $q$DO $d$ BEGIN IF (SELECT count(*) FROM pg_attribute WHERE attname IN ('key_text', 'match_key_text')
        AND atttypid = 'bytea'::regtype AND attrelid IN ('perennial_task_runs'::regclass, 'perennial_workflow_runs'::regclass,
        'perennial_workflow_run_signals'::regclass)) <> 3 THEN
        RAISE check_violation USING CONSTRAINT = 'key_text_not_bytea'; END IF; END $d$$q$);

-- (2): the digest of the plain payload of a signal
SELECT ddl_case('K', 'signal: with its payload digest', 'ACCEPT', ddl_signal53_sql('uuidv7()', '1'));
SELECT ddl_case('K', 'signal: no payload digest', 'REFUSE not_null:payload_digest',
    $q$INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, payload) VALUES (uuidv7(), uuidv7(), uuidv7(), 1, now(), 1, 3, 1, '\x00')$q$);

-- (6): the new indexes and the clock functions exist with their forms
SELECT ddl_case('K', 'index: live_by_task on attempts is gone', 'REFUSE live_by_task_missing',
    $q$DO $d$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_indexes WHERE indexname = 'perennial_queue_entries_attempts_live_by_task'
        AND indexdef LIKE '%(task_name_id, subject_id) WHERE (origin <> 4)') THEN
        RAISE check_violation USING CONSTRAINT = 'live_by_task_missing'; END IF; END $d$$q$);
SELECT ddl_case('K', 'index: the fires of a schedule on task runs and workflow runs (origin 2)', 'ACCEPT',
    $q$DO $d$ BEGIN IF (SELECT count(*) FROM pg_indexes WHERE indexname IN ('perennial_task_runs_fires', 'perennial_workflow_runs_fires')
        AND indexdef LIKE '%(schedule_name_id, id) WHERE (origin = 2)') <> 2 THEN
        RAISE check_violation USING CONSTRAINT = 'fires_missing'; END IF; END $d$$q$);
SELECT ddl_case('K', 'index: the reruns of a run, partial', 'ACCEPT',
    $q$DO $d$ BEGIN IF (SELECT count(*) FROM pg_indexes WHERE indexname IN ('perennial_task_runs_reruns', 'perennial_workflow_runs_reruns')
        AND indexdef LIKE '%IS NOT NULL)') <> 2 THEN
        RAISE check_violation USING CONSTRAINT = 'reruns_missing'; END IF; END $d$$q$);
SELECT ddl_case('K', 'function: perennial_now is STABLE, its body SELECT now', 'ACCEPT',
    $q$DO $d$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'perennial_now' AND provolatile = 's'
        AND prosrc = 'SELECT pg_catalog.now()') THEN RAISE check_violation USING CONSTRAINT = 'perennial_now_form'; END IF; END $d$$q$);
SELECT ddl_case('K', 'function: perennial_clock_timestamp is VOLATILE, its body SELECT clock_timestamp', 'ACCEPT',
    $q$DO $d$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'perennial_clock_timestamp' AND provolatile = 'v'
        AND prosrc = 'SELECT pg_catalog.clock_timestamp()') THEN RAISE check_violation USING CONSTRAINT = 'perennial_clock_form'; END IF; END $d$$q$);
SELECT ddl_case('K', 'function: perennial_now equals now in one transaction', 'ACCEPT',
    $q$DO $d$ BEGIN IF perennial_now() <> now() THEN RAISE check_violation USING CONSTRAINT = 'perennial_now_value'; END IF; END $d$$q$);

\echo '== DDL check cases'
SELECT n, part, CASE WHEN pass THEN 'PASS' ELSE 'FAIL' END AS result, expected, got, detail, name
FROM ddl_results ORDER BY n;
-- Part L of the DDL check of the CHECKs and the
-- foreign keys that adds or changes (,,: the codes with no gap,
-- the sweep marks, the schedule state, the typed worker snapshot, the registry foreign keys;: the leaf width;
-- : the feed tables;: the attempt queue and the wake-up queue), each condition with at least one row that
-- passes and one that fails. Inserted by before the summary of ddl_check_v57.sql. The cases are
-- written in codes. Accepted rows stay (as in parts A to K); the registry rows of this part have ids 9001 and up.

CREATE TABLE perennial_task_run_published_values_c1 PARTITION OF perennial_task_run_published_values FOR VALUES IN (1);
CREATE TABLE ddl_feed_events_p1 PARTITION OF perennial_feed_events FOR VALUES FROM (1) TO (1000001);

-- L1 registry rows that the later cases name (each an accepted case)
SELECT ddl_case('L', 'L1 queue 9001', 'ACCEPT', $q$INSERT INTO perennial_queues VALUES (9001, 50, 1, 'l.queue')$q$);
SELECT ddl_case('L', 'L1 task options 9001', 'ACCEPT',
    $q$INSERT INTO perennial_task_options VALUES (9001, '00000000-0000-0000-0000-000000009001', '\x00')$q$);
SELECT ddl_case('L', 'L1 worker 9001', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (9001, 0, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, NULL, NULL, 1, 'h', 'p', '\x00', 1)$q$);
SELECT ddl_case('L', 'L1 workflow 9001 (a durable function)', 'ACCEPT', $q$INSERT INTO perennial_workflows VALUES (9001, 2, 'l.durable')$q$);
SELECT ddl_case('L', 'L1 workflow 9002 (a graph)', 'ACCEPT', $q$INSERT INTO perennial_workflows VALUES (9002, 1, 'l.graph')$q$);
SELECT ddl_case('L', 'L1 task name 9001', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (9001, 9001, 9001, NULL, 9001, 1, 2, NULL, 'l.task', 1)$q$);
SELECT ddl_case('L', 'L1 schedule name 9001', 'ACCEPT', $q$INSERT INTO perennial_schedule_names VALUES (9001, 'l.schedule')$q$);
SELECT ddl_case('L', 'L1 retention class 9001: 31 days, 2-day leaves', 'ACCEPT',
    $q$INSERT INTO perennial_retention_classes VALUES (9001, 1, 1, 31, 2)$q$);

-- L2 a run limit declares WAIT (1) or REFUSE (2)
SELECT ddl_case('L', 'L2 run limit: WAIT', 'ACCEPT', $q$INSERT INTO perennial_run_limits VALUES (9001, 5, NULL, 1, 'l.wait', NULL, 1, 1)$q$);
SELECT ddl_case('L', 'L2 run limit: REFUSE', 'ACCEPT', $q$INSERT INTO perennial_run_limits VALUES (9002, 5, NULL, 2, 'l.refuse', NULL, 1, 1)$q$);
SELECT ddl_case('L', 'L2 run limit: when_full 3', 'REFUSE perennial_run_limits_when_full_known',
    $q$INSERT INTO perennial_run_limits VALUES (9003, 5, NULL, 3, 'l.three', NULL, 1, 1)$q$);
SELECT ddl_case('L', 'L2 run limit: no when_full', 'REFUSE not_null:when_full',
    $q$INSERT INTO perennial_run_limits VALUES (9004, 5, NULL, NULL, 'l.none', NULL, 1, 1)$q$);
SELECT ddl_case('L', 'L2 run limit: no initial_max_open', 'REFUSE not_null:initial_max_open',
    $q$INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, when_full, name)
        VALUES (9005, 5, NULL, 1, 'l.no.seed')$q$);

-- L3 the workflow versions of part L (registry foreign keys: workflow, run limit, queue)
SELECT ddl_case('L', 'L3 version 9001 of workflow 9001', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9001, 9001, NULL, NULL, 9001, 50, 1, 2, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L3 version 9002 of workflow 9002 (a graph)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9002, 9002, NULL, 9002, 9001, 50, 1, 2, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L3 FK version: an unknown workflow', 'REFUSE perennial_workflow_versions_workflow_fkey',
    $q$INSERT INTO perennial_workflow_versions VALUES (9003, 9999, NULL, NULL, 9001, 50, 1, 2, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L3 FK version: an unknown run limit', 'REFUSE perennial_workflow_versions_run_limit_fkey',
    $q$INSERT INTO perennial_workflow_versions VALUES (9004, 9001, NULL, 9999, 9001, 50, 2, 2, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L3 FK version: an unknown wake-up queue', 'REFUSE perennial_workflow_versions_queue_fkey',
    $q$INSERT INTO perennial_workflow_versions VALUES (9005, 9001, NULL, NULL, 9999, 50, 3, 2, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);

-- L4 the other registry foreign keys: one refused row per key, with every other reference valid
SELECT ddl_case('L', 'L4 FK task name: unknown options', 'REFUSE perennial_task_names_options_fkey',
    $q$INSERT INTO perennial_task_names VALUES (9002, 9999, 9001, NULL, 9001, 1, 2, NULL, 'l.fk1', 1)$q$);
SELECT ddl_case('L', 'L4 FK task name: unknown registrant worker', 'REFUSE perennial_task_names_registered_by_fkey',
    $q$INSERT INTO perennial_task_names VALUES (9002, 9001, 9999, NULL, 9001, 1, 2, NULL, 'l.fk2', 1)$q$);
SELECT ddl_case('L', 'L4 FK task name: unknown run limit', 'REFUSE perennial_task_names_run_limit_fkey',
    $q$INSERT INTO perennial_task_names VALUES (9002, 9001, 9001, 9999, 9001, 1, 2, 1, 'l.fk3', 1)$q$);
SELECT ddl_case('L', 'L4 FK task name: unknown queue', 'REFUSE perennial_task_names_queue_fkey',
    $q$INSERT INTO perennial_task_names VALUES (9002, 9001, 9001, NULL, 9999, 1, 2, NULL, 'l.fk4', 1)$q$);
SELECT ddl_case('L', 'L4 task name 9002 that names the REFUSE limit', 'ACCEPT',
    $q$INSERT INTO perennial_task_names VALUES (9002, 9001, 9001, 9002, 9001, 1, 2, 1, 'l.task.refuse', 1)$q$);
SELECT ddl_case('L', 'L4 FK version wait: unknown version', 'REFUSE perennial_workflow_version_waits_version_fkey',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9999, 9001, 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L4 version wait of version 9001 on task 9001', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9001, 9001, 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L4 FK claim route: unknown queue', 'REFUSE perennial_claim_routes_queue_fkey',
    $q$INSERT INTO perennial_claim_routes VALUES (9001, NULL, 9999, 1, 2)$q$);
SELECT ddl_case('L', 'L4 FK claim route: unknown version', 'REFUSE perennial_claim_routes_version_fkey',
    $q$INSERT INTO perennial_claim_routes VALUES (9001, 9999, 9001, 2, 2)$q$);
SELECT ddl_case('L', 'L4 claim route 9001 (attempts of queue 9001)', 'ACCEPT',
    $q$INSERT INTO perennial_claim_routes VALUES (9001, NULL, 9001, 1, 2)$q$);
SELECT ddl_case('L', 'L4 FK route priority: unknown route', 'REFUSE perennial_route_priorities_route_fkey',
    $q$INSERT INTO perennial_route_priorities VALUES (9999, 50)$q$);
SELECT ddl_case('L', 'L4 route priority of route 9001', 'ACCEPT', $q$INSERT INTO perennial_route_priorities VALUES (9001, 50)$q$);
SELECT ddl_case('L', 'L4 FK signal name: unknown workflow', 'REFUSE perennial_signal_names_workflow_fkey',
    $q$INSERT INTO perennial_signal_names VALUES (9001, 9999, 1, 1, 'l.signal')$q$);
SELECT ddl_case('L', 'L4 signal name: the reserved name of a durable function workflow', 'ACCEPT',
    $q$INSERT INTO perennial_signal_names VALUES (9001, 9001, 1, 1, 'perennial.end_request')$q$);
SELECT ddl_case('L', 'L4 FK schedule definition: unknown schedule name', 'REFUSE perennial_schedule_definitions_name_fkey',
    $q$INSERT INTO perennial_schedule_definitions VALUES (9999, NULL, uuidv7(), now(), NULL, 9001, NULL, NULL, 1, NULL, 9001, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('L', 'L4 FK schedule definition: unknown task', 'REFUSE perennial_schedule_definitions_task_fkey',
    $q$INSERT INTO perennial_schedule_definitions VALUES (9001, NULL, uuidv7(), now(), NULL, 9999, NULL, NULL, 1, NULL, 9001, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('L', 'L4 FK schedule definition: unknown workflow', 'REFUSE perennial_schedule_definitions_workflow_fkey',
    $q$INSERT INTO perennial_schedule_definitions VALUES (9001, NULL, uuidv7(), now(), NULL, NULL, 9999, 1, 1, NULL, 9001, 1, 2, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('L', 'L4 FK schedule definition: unknown retention class', 'REFUSE perennial_schedule_definitions_class_fkey',
    $q$INSERT INTO perennial_schedule_definitions VALUES (9001, NULL, uuidv7(), now(), NULL, 9001, NULL, NULL, 1, NULL, 9999, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('L', 'L4 FK refused fire: unknown schedule name', 'REFUSE perennial_schedule_fire_refusals_name_fkey',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES (now(), now(), 9999, 0, 1)$q$);
SELECT ddl_case('L', 'L4 FK permit pool: unknown queue', 'REFUSE perennial_queue_permit_pools_queue_fkey',
    $q$INSERT INTO perennial_queue_permit_pools VALUES (9001, 10, 9999, 1, 1)$q$);
SELECT ddl_case('L', 'L4 permit pool 9001 of queue 9001', 'ACCEPT', $q$INSERT INTO perennial_queue_permit_pools VALUES (9001, 10, 9001, 1, 1)$q$);
SELECT ddl_case('L', 'L4 FK permit stripe: unknown pool', 'REFUSE perennial_queue_permit_stripes_pool_fkey',
    $q$INSERT INTO perennial_queue_permit_stripes VALUES (9999, 1, 10, 10)$q$);
SELECT ddl_case('L', 'L4 permit stripe of pool 9001', 'ACCEPT', $q$INSERT INTO perennial_queue_permit_stripes VALUES (9001, 1, 10, 10)$q$);
SELECT ddl_case('L', 'L4 FK queue pause: unknown queue', 'REFUSE perennial_queue_pauses_queue_fkey',
    $q$INSERT INTO perennial_queue_pauses VALUES (uuidv7(), now(), 9999)$q$);
SELECT ddl_case('L', 'L4 FK growth: unknown run limit', 'REFUSE perennial_run_limit_growths_limit_fkey',
    $q$INSERT INTO perennial_run_limit_growths VALUES (9999, uuidv7(), NULL)$q$);
SELECT ddl_case('L', 'L4 FK cluster settings: the one row names an unknown registrant worker', 'REFUSE perennial_cluster_settings_registered_by_fkey',
    $q$UPDATE perennial_cluster_settings SET registered_by = 9999$q$);
SELECT ddl_case('L', 'schedule set: a name and its registrant worker', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_sets VALUES (9001, 'l.set')$q$);
SELECT ddl_case('L', 'schedule set: a name registered twice', 'REFUSE perennial_schedule_sets_pkey',
    $q$INSERT INTO perennial_schedule_sets VALUES (9001, 'l.set')$q$);
SELECT ddl_case('L', 'schedule set: a name of 256 bytes', 'REFUSE perennial_schedule_sets_name_length',
    $q$INSERT INTO perennial_schedule_sets VALUES (9001, repeat('s', 256))$q$);
SELECT ddl_case('L', 'schedule set: no registrant', 'REFUSE not_null:registered_by',
    $q$INSERT INTO perennial_schedule_sets VALUES (NULL, 'l.set.no_registrant')$q$);
SELECT ddl_case('L', 'L4 FK schedule set: unknown registrant worker', 'REFUSE perennial_schedule_sets_registered_by_fkey',
    $q$INSERT INTO perennial_schedule_sets VALUES (9999, 'l.set.fk')$q$);
SELECT ddl_case('L', 'L4 FK partition range: unknown retention class', 'REFUSE perennial_partition_ranges_class_fkey',
    $q$INSERT INTO perennial_partition_ranges VALUES ('05000000-0000-0000-0000-000000000000', '06000000-0000-0000-0000-000000000000', NULL, NULL, NULL, NULL, 9001, 9999, 1)$q$);

-- L5: the versions that a live worker serves
SELECT ddl_case('L', 'L5 worker version: version 9001 served by worker 9001', 'ACCEPT',
    $q$INSERT INTO perennial_worker_workflow_versions VALUES (9001, 9001)$q$);
SELECT ddl_case('L', 'L5 worker version: the same pair again', 'REFUSE perennial_worker_workflow_versions_pkey',
    $q$INSERT INTO perennial_worker_workflow_versions VALUES (9001, 9001)$q$);
SELECT ddl_case('L', 'L5 FK worker version: unknown version', 'REFUSE perennial_worker_workflow_versions_version_fkey',
    $q$INSERT INTO perennial_worker_workflow_versions VALUES (9999, 9001)$q$);
SELECT ddl_case('L', 'L5 FK worker version: unknown worker', 'REFUSE perennial_worker_workflow_versions_worker_fkey',
    $q$INSERT INTO perennial_worker_workflow_versions VALUES (9001, 9999)$q$);

-- L6 a hook target names a workflow version
SELECT ddl_case('L', 'L6 hook target: a workflow version', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (9001, NULL, 9001, NULL, 2, NULL)$q$);
SELECT ddl_case('L', 'L6 hook target: a task (kind 1) that also names a version', 'REFUSE perennial_hook_targets_shape',
    $q$INSERT INTO perennial_hook_targets VALUES (9002, 9001, 9001, NULL, 1, 2)$q$);
SELECT ddl_case('L', 'L6 FK hook target: unknown version', 'REFUSE perennial_hook_targets_version_fkey',
    $q$INSERT INTO perennial_hook_targets VALUES (9003, NULL, 9999, NULL, 2, NULL)$q$);
SELECT ddl_case('L', 'L6 FK hook target: unknown task', 'REFUSE perennial_hook_targets_task_fkey',
    $q$INSERT INTO perennial_hook_targets VALUES (9004, 9999, NULL, NULL, 1, 2)$q$);
SELECT ddl_case('L', 'L6 hook target: no column workflow_id', 'REFUSE undefined_column:workflow_id',
    $q$INSERT INTO perennial_hook_targets (workflow_id) VALUES (1)$q$);

-- L7 value names of a task or of a workflow; the published values of a task run
SELECT ddl_case('L', 'L7 value name: of a task', 'ACCEPT',
    $q$INSERT INTO perennial_value_names VALUES (9001, NULL, 9001, 1, 'progress')$q$);
SELECT ddl_case('L', 'L7 value name: of a workflow, the same text', 'ACCEPT',
    $q$INSERT INTO perennial_value_names VALUES (9002, 9001, NULL, 2, 'progress')$q$);
SELECT ddl_case('L', 'L7 value name: the same name of the same task', 'REFUSE perennial_value_names_identity',
    $q$INSERT INTO perennial_value_names VALUES (9003, NULL, 9001, 1, 'progress')$q$);
SELECT ddl_case('L', 'L7 value name: owner kind 1 with a workflow', 'REFUSE perennial_value_names_owner',
    $q$INSERT INTO perennial_value_names VALUES (9004, 9001, NULL, 1, 'x')$q$);
SELECT ddl_case('L', 'L7 value name: owner kind 2 with a task', 'REFUSE perennial_value_names_owner',
    $q$INSERT INTO perennial_value_names VALUES (9004, NULL, 9001, 2, 'x')$q$);
SELECT ddl_case('L', 'L7 value name: both owners', 'REFUSE perennial_value_names_owner',
    $q$INSERT INTO perennial_value_names VALUES (9004, 9001, 9001, 1, 'x')$q$);
SELECT ddl_case('L', 'L7 value name: owner kind 3', 'REFUSE perennial_value_names_owner',
    $q$INSERT INTO perennial_value_names VALUES (9004, NULL, 9001, 3, 'x')$q$);
SELECT ddl_case('L', 'L7 FK value name: unknown task', 'REFUSE perennial_value_names_task_fkey',
    $q$INSERT INTO perennial_value_names VALUES (9004, NULL, 9999, 1, 'x')$q$);
SELECT ddl_case('L', 'L7 FK value name: unknown workflow', 'REFUSE perennial_value_names_workflow_fkey',
    $q$INSERT INTO perennial_value_names VALUES (9004, 9999, NULL, 2, 'x')$q$);
SELECT ddl_case('L', 'L7 task run published value: first publish', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_published_values VALUES ('00000000-0000-7000-8000-000000009001', now(), 7, 9001, 1, 1, 1, '\x01')$q$);
SELECT ddl_case('L', 'L7 task run published value: the same task run and name again (one row per name)', 'REFUSE perennial_task_run_published_values_pkey',
    $q$INSERT INTO perennial_task_run_published_values VALUES ('00000000-0000-7000-8000-000000009001', now(), 7, 9001, 2, 1, 1, '\x02')$q$);
SELECT ddl_case('L', 'L7 task run published value: publish count 0', 'REFUSE perennial_task_run_published_values_shape',
    $q$INSERT INTO perennial_task_run_published_values VALUES (uuidv7(), now(), 7, 9001, 0, 1, 1, '\x01')$q$);
SELECT ddl_case('L', 'L7 task run published value: attempt 22 (smallint max 32,767)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_published_values VALUES (uuidv7(), now(), 7, 9001, 1, 22, 1, '\x01')$q$);
SELECT ddl_case('L', 'L7 task run published value: value name 0', 'REFUSE perennial_task_run_published_values_shape',
    $q$INSERT INTO perennial_task_run_published_values VALUES (uuidv7(), now(), 7, 0, 1, 1, 1, '\x01')$q$);
SELECT ddl_case('L', 'L7 the progress table is gone', 'REFUSE undefined_table:perennial_task_run_progress',
    $q$INSERT INTO perennial_task_run_progress VALUES (uuidv7(), 7, now(), 1, 1, '\x01')$q$);

-- change waiters and notices of a task run's published value
SELECT ddl_case('L', 'waiter: fact 3 of a task run with its publish count token', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 9001, NULL, 0, 3, 1, 3)$q$);
SELECT ddl_case('L', 'waiter: fact 3 of a task run with a state change token', 'REFUSE perennial_run_change_waiters_fact_shape',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 9001, 1, NULL, 3, 1, 3)$q$);
SELECT ddl_case('L', 'waiter: fact 3 of a task run with a negative count', 'REFUSE perennial_run_change_waiters_fact_shape',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 9001, NULL, -1, 3, 1, 3)$q$);
SELECT ddl_case('L', 'waiter: fact 3 of a workflow run with its publish count token', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 9002, NULL, 0, 3, 2, 3)$q$);
SELECT ddl_case('L', 'waiter: fact 3 with both tokens', 'REFUSE perennial_run_change_waiters_fact_shape',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 9002, 1, 0, 3, 2, 3)$q$);
SELECT ddl_case('L', 'waiter: fact 1 with a publish count', 'REFUSE perennial_run_change_waiters_fact_shape',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 0, NULL, 0, 3, 1, 1)$q$);
SELECT ddl_case('L', 'waiter: fact 2 token state 6 (quarantined while paused)', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 0, 6, NULL, 3, 2, 2)$q$);
SELECT ddl_case('L', 'waiter: fact 2 token 0 (a state change count starts at 1)', 'REFUSE perennial_run_change_waiters_fact_shape',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 0, 0, NULL, 3, 2, 2)$q$);
SELECT ddl_case('L', 'waiter: fact 2 with a publish count', 'REFUSE perennial_run_change_waiters_fact_shape',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 0, NULL, 0, 3, 2, 2)$q$);
SELECT ddl_case('L', 'notice: fact 3 of a task run', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_notices VALUES (uuidv7(), now(), 9001, 1, 3)$q$);
SELECT ddl_case('L', 'notice: fact 2 of a task run (a task run has no state fact)', 'REFUSE perennial_run_change_notices_fact',
    $q$INSERT INTO perennial_run_change_notices VALUES (uuidv7(), now(), 0, 1, 2)$q$);
SELECT ddl_case('L', 'notice: fact 3 with value name 0', 'REFUSE perennial_run_change_notices_fact',
    $q$INSERT INTO perennial_run_change_notices VALUES (uuidv7(), now(), 0, 1, 3)$q$);

-- L9 one key window
SELECT ddl_case('L', 'L9 key: open, keep 0', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '0', 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L9 key: ended, keep 30 days', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), now() + interval '30 days', interval '30 days', 2, 2, 3)$q$);
SELECT ddl_case('L', 'L9 key: keep 30 days and 1 microsecond (30-day cap dropped)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '30 days 0.000001 second', 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L9 key: a negative keep', 'REFUSE perennial_idempotency_keys_keep_range',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '-1 second', 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L9 key: ended with no expiry', 'REFUSE perennial_idempotency_keys_expiry_by_state',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '1 day', 1, 2, 1)$q$);
SELECT ddl_case('L', 'L9 key: open with an expiry', 'REFUSE perennial_idempotency_keys_expiry_by_state',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), now(), interval '1 day', 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L9 key: no column replays_for', 'REFUSE undefined_column:replays_for',
    $q$INSERT INTO perennial_idempotency_keys (replays_for) VALUES (interval '1 day')$q$);
SELECT ddl_case('L', 'L9 key: no column window_kind', 'REFUSE undefined_column:window_kind',
    $q$INSERT INTO perennial_idempotency_keys (window_kind) VALUES (1)$q$);
SELECT ddl_case('L', 'L9 the key replay table is gone', 'REFUSE undefined_table:perennial_idempotency_key_replays',
    $q$INSERT INTO perennial_idempotency_key_replays VALUES (uuidv7(), uuidv7(), uuidv7(), now(), 1, 1)$q$);

-- L10: one sweep mark table, one row per record kind
SELECT ddl_case('L', 'L10 sweep mark: applied caller commands (kind 1)', 'ACCEPT',
    $q$INSERT INTO perennial_sweep_marks VALUES ('-infinity', 1)$q$);
SELECT ddl_case('L', 'L10 sweep mark: operator commands (kind 2) again (the plain row of part H holds kind 2)', 'REFUSE perennial_sweep_marks_pkey',
    $q$INSERT INTO perennial_sweep_marks VALUES ('-infinity', 2)$q$);
SELECT ddl_case('L', 'L10 sweep mark: kind 1 again', 'REFUSE perennial_sweep_marks_pkey',
    $q$INSERT INTO perennial_sweep_marks VALUES (now(), 1)$q$);
SELECT ddl_case('L', 'L10 sweep mark: kind 3', 'REFUSE perennial_sweep_marks_kind_known',
    $q$INSERT INTO perennial_sweep_marks VALUES (now(), 3)$q$);
SELECT ddl_case('L', 'L10 sweep mark: +infinity forbidden', 'REFUSE perennial_sweep_marks_not_plus_infinity',
    $q$INSERT INTO perennial_sweep_marks VALUES ('infinity'::timestamptz, 1)$q$);
SELECT ddl_case('L', 'L10 the caller command sweep mark table is gone', 'REFUSE undefined_table:perennial_caller_command_sweep_mark',
    $q$INSERT INTO perennial_caller_command_sweep_mark VALUES (now())$q$);
SELECT ddl_case('L', 'L10 the operator command sweep mark table is gone', 'REFUSE undefined_table:perennial_operator_command_sweep_mark',
    $q$INSERT INTO perennial_operator_command_sweep_mark VALUES (now())$q$);

-- L11: the schedule state by schedule_name_id, with the pause as its firing state
SELECT ddl_case('L', 'L11 schedule state: firing', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_state VALUES (9001, now(), NULL, NULL, NULL, NULL, NULL, 0, 0, 1, decode(repeat('ab', 32), 'hex'), now(), false)$q$);
SELECT ddl_case('L', 'L11 schedule state: the same schedule again', 'REFUSE perennial_schedule_state_pkey',
    $q$INSERT INTO perennial_schedule_state VALUES (9001, now(), NULL, NULL, NULL, NULL, NULL, 0, 0, 1, decode(repeat('ab', 32), 'hex'), now(), false)$q$);
SELECT ddl_case('L', 'L11 FK schedule state: unknown schedule name', 'REFUSE perennial_schedule_state_name_fkey',
    $q$INSERT INTO perennial_schedule_state VALUES (9999, now(), NULL, NULL, NULL, NULL, NULL, 0, 0, 1, decode(repeat('ab', 32), 'hex'), now(), false)$q$);
SELECT ddl_case('L', 'L11 schedule state: paused with its time and command', 'ACCEPT',
    $q$UPDATE perennial_schedule_state SET firing_state = 2, paused_at = now(), pause_command_id = uuidv7() WHERE schedule_name_id = 9001$q$);
SELECT ddl_case('L', 'L11 schedule state: paused without its command', 'REFUSE perennial_schedule_state_pause_by_state',
    $q$UPDATE perennial_schedule_state SET pause_command_id = NULL WHERE schedule_name_id = 9001$q$);
SELECT ddl_case('L', 'L11 schedule state: firing with a pause time', 'REFUSE perennial_schedule_state_pause_by_state',
    $q$UPDATE perennial_schedule_state SET firing_state = 1, pause_command_id = NULL WHERE schedule_name_id = 9001$q$);
SELECT ddl_case('L', 'L11 schedule state: resumed (firing, no pause facts, resumed_at)', 'ACCEPT',
    $q$UPDATE perennial_schedule_state SET firing_state = 1, paused_at = NULL, pause_command_id = NULL, resumed_at = now() WHERE schedule_name_id = 9001$q$);
SELECT ddl_case('L', 'L11 schedule state: firing state 3', 'REFUSE perennial_schedule_state_pause_by_state',
    $q$UPDATE perennial_schedule_state SET firing_state = 3 WHERE schedule_name_id = 9001$q$);
SELECT ddl_case('L', 'L11 schedule state: no column schedule_name', 'REFUSE undefined_column:schedule_name',
    $q$INSERT INTO perennial_schedule_state (schedule_name) VALUES ('nightly')$q$);
SELECT ddl_case('L', 'L11 the schedule pause table is gone', 'REFUSE undefined_table:perennial_schedule_pauses',
    $q$INSERT INTO perennial_schedule_pauses VALUES (uuidv7(), now(), 9001)$q$);

-- L12 + = B: the typed worker snapshot (solo-at-once probation: child_states 1..3, no child_incident_ids); every
-- child in state p_state, and the drain clock lists p_drain_started and p_drain_deadline
CREATE FUNCTION l_snapshot(p_cols text DEFAULT '', p_vals text DEFAULT '', p_children int DEFAULT 1,
                           p_child_count int DEFAULT 1, p_state int DEFAULT 1, p_drain_started text DEFAULT '{}',
                           p_drain_deadline text DEFAULT '{}') RETURNS text LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_worker_states (worker_id, snapshot_at, worker_started_at, memory_bytes,
    children_memory_bytes, pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, seats_isolated,
    seats_shared_async, seats_shared_thread, seats_down, child_process_count, tasks_without_body_count, telemetry_state,
    handler_child_state, queue_ids, child_pids, child_modes, child_states, child_occupants, child_stuck,
    child_drain_started_at, child_drain_deadline, tasks_without_body, hostname, profile_name, app_databases_without_listen,
    app_databases_without_listen_since%s)
    VALUES (9001, clock_timestamp(), now(), 104857600, NULL, 4001, 250, 3, 1, 2, 4, 2, 0, 0, %s, 0, 3, 1,
    '{1}', %s, %s, %s, %s, %s, %s, %s, '{}', 'host-a', 'default', '{}', '{}'%s)$f$,
    CASE WHEN p_cols = '' THEN '' ELSE ', ' || p_cols END, p_child_count,
    quote_literal(array_fill(5001, ARRAY[p_children])::text), quote_literal(array_fill(2, ARRAY[p_children])::text),
    quote_literal(array_fill(p_state, ARRAY[p_children])::text), quote_literal(array_fill(3, ARRAY[p_children])::text),
    quote_literal(array_fill(0, ARRAY[p_children])::text), quote_literal(p_drain_started),
    quote_literal(p_drain_deadline),
    CASE WHEN p_vals = '' THEN '' ELSE ', ' || p_vals END)
$$;
SELECT ddl_case('L', 'L12 worker snapshot: one child process', 'ACCEPT', l_snapshot());
SELECT ddl_case('L', 'L12 worker snapshot: a worker name of 255 bytes with a space', 'ACCEPT',
    replace(l_snapshot(), $x$'default'$x$, quote_literal('mail ' || repeat('w', 250))));
SELECT ddl_case('L', 'L12 worker snapshot: an empty worker name', 'REFUSE perennial_worker_states_names',
    replace(l_snapshot(), $x$'default'$x$, $x$''$x$));
SELECT ddl_case('L', 'L12 worker snapshot: a worker name of 256 bytes', 'REFUSE perennial_worker_states_names',
    replace(l_snapshot(), $x$'default'$x$, quote_literal(repeat('w', 256))));
SELECT ddl_case('L', 'L12 worker snapshot: 64 child processes (MONITORING_LIST_CAP)', 'ACCEPT', l_snapshot(p_children => 64, p_child_count => 70));
SELECT ddl_case('L', 'L12 worker snapshot: 65 child processes', 'REFUSE perennial_worker_states_child_list', l_snapshot(p_children => 65, p_child_count => 70));
SELECT ddl_case('L', 'L12 worker snapshot: a list longer than its total', 'REFUSE perennial_worker_states_child_list', l_snapshot(p_children => 2, p_child_count => 1));
SELECT ddl_case('L', 'L12 worker snapshot: no child process (empty lists)', 'ACCEPT', l_snapshot(p_children => 0, p_child_count => 0));
SELECT ddl_case('L', 'L12 worker snapshot: a draining child process with its drain clock', 'ACCEPT',
    l_snapshot(p_state => 2, p_drain_started => '{"2027-01-15 08:00:00+00"}',
               p_drain_deadline => '{"2027-01-15 08:05:00+00"}'));
SELECT ddl_case('L', 'L12 worker snapshot: a draining child process with no drain clock',
    'REFUSE perennial_worker_states_child_drain_clocks', l_snapshot(p_state => 2));
SELECT ddl_case('L', 'L12 worker snapshot: a drain clock beside a serving child process',
    'REFUSE perennial_worker_states_child_drain_clocks',
    l_snapshot(p_drain_started => '{"2027-01-15 08:00:00+00"}', p_drain_deadline => '{"2027-01-15 08:05:00+00"}'));
SELECT ddl_case('L', 'L12 worker snapshot: a drain clock start with no deadline',
    'REFUSE perennial_worker_states_child_drain_clocks',
    l_snapshot(p_state => 2, p_drain_started => '{"2027-01-15 08:00:00+00"}'));
SELECT ddl_case('L', 'L12 worker snapshot: a drain clock with a NULL start',
    'REFUSE perennial_worker_states_child_drain_clocks',
    l_snapshot(p_state => 2, p_drain_started => '{NULL}', p_drain_deadline => '{"2027-01-15 08:05:00+00"}'));
SELECT ddl_case('L', 'L12 worker snapshot: an app database with no name in the list of the relays without a LISTEN',
    'REFUSE perennial_worker_states_app_databases_list', replace(l_snapshot(), $x$'default', '{}'$x$, $x$'default', '{NULL}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: an app database with no time in the list of the relays without a LISTEN',
    'REFUSE perennial_worker_states_app_databases_list', replace(l_snapshot(), $x$'default', '{}'$x$, $x$'default', '{orders}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: telemetry state 5', 'REFUSE perennial_worker_states_telemetry_known',
    replace(l_snapshot(), ', 0, 3, 1,' || chr(10), ', 0, 5, 1,' || chr(10)));
SELECT ddl_case('L', 'L12 worker snapshot: handler child state 5', 'REFUSE perennial_worker_states_handler_child_known',
    replace(l_snapshot(), ', 0, 3, 1,' || chr(10), ', 0, 3, 5,' || chr(10)));
SELECT ddl_case('L', 'L12 worker snapshot: handler child state 0', 'REFUSE perennial_worker_states_handler_child_known',
    replace(l_snapshot(), ', 0, 3, 1,' || chr(10), ', 0, 3, 0,' || chr(10)));
SELECT ddl_case('L', 'L12 worker snapshot: a child state 4 (closing)', 'ACCEPT',
    replace(l_snapshot(), $x$'{2}', '{1}', '{3}'$x$, $x$'{2}', '{4}', '{3}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: a child state 5', 'REFUSE perennial_worker_states_child_list',
    replace(l_snapshot(), $x$'{2}', '{1}', '{3}'$x$, $x$'{2}', '{5}', '{3}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: a child mode 4', 'REFUSE perennial_worker_states_child_list',
    replace(l_snapshot(), $x$'{2}', '{1}'$x$, $x$'{4}', '{1}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: 1,001 seat occupants in one child process', 'REFUSE perennial_worker_states_child_list',
    replace(l_snapshot(), $x$'{3}', '{0}', '{}'$x$, $x$'{1001}', '{0}', '{}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: modes and pids of different lengths', 'REFUSE perennial_worker_states_child_list',
    replace(l_snapshot(), $x$'{2}', '{1}'$x$, $x$'{2,2}', '{1}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: a NULL queue id', 'REFUSE perennial_worker_states_queues_list',
    replace(l_snapshot(), $x$'{1}', '{5001}'$x$, $x$'{1,NULL}', '{5001}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: a list of two dimensions', 'REFUSE perennial_worker_states_queues_list',
    replace(l_snapshot(), $x$'{1}', '{5001}'$x$, $x$'{{1},{2}}', '{5001}'$x$));
SELECT ddl_case('L', 'L12 worker snapshot: 65 task names without a body', 'REFUSE perennial_worker_states_tasks_without_body_list',
    replace(replace(l_snapshot(), $x$'{}', 'host-a'$x$, quote_literal(array_fill(1, ARRAY[65])::text) || $x$, 'host-a'$x$), ', 1, 0, 3,', ', 1, 70, 3,'));
SELECT ddl_case('L', 'L12 worker snapshot: a negative count', 'REFUSE perennial_worker_states_counts',
    replace(l_snapshot(), ', 3, 1, 2, 4, 2, 0, 0,', ', -3, 1, 2, 4, 2, 0, 0,'));
SELECT ddl_case('L', 'L12 worker snapshot: an empty host name', 'REFUSE perennial_worker_states_names',
    replace(l_snapshot(), $x$'host-a'$x$, $x$''$x$));
SELECT ddl_case('L', 'L12 worker snapshot: no column processes (the 0.8.2 configuration columns are gone)', 'REFUSE undefined_column:processes',
    $q$INSERT INTO perennial_worker_states (processes) VALUES (4)$q$);
SELECT ddl_case('L', 'L12 worker snapshot: no column child_processes (the jsonb objects are gone)', 'REFUSE undefined_column:child_processes',
    $q$INSERT INTO perennial_worker_states (child_processes) VALUES ('{"v": 2}')$q$);
SELECT ddl_case('L', 'L12 worker snapshot: no column child_incident_ids (retired under solo-at-once probation)', 'REFUSE undefined_column:child_incident_ids',
    $q$INSERT INTO perennial_worker_states (child_incident_ids) VALUES ('{0}')$q$);

-- L13: the codes with no gap
SELECT ddl_case('L', 'L13 run: state 6 (quarantined while paused; code 11) at the crash limit', 'ACCEPT', k_run(6));
SELECT ddl_case('L', 'L13 run: state 6 with JOURNAL_MISMATCH (not an engine stop of a paused run)', 'REFUSE perennial_workflow_runs_quarantine_by_state', k_run(6, p_quarantine => '2'));
SELECT ddl_case('L', 'L13 run: state 6 with a pending version move (the states 1, 2, 3 and 6)', 'ACCEPT', k_run(6, p_pending => '3'));
SELECT ddl_case('L', 'L13 run: state 11 (no such state in )', 'REFUSE perennial_workflow_runs_state_known', k_run(11, p_quarantine => 'NULL', p_pause => 'NULL'));
SELECT ddl_case('L', 'L13 run: paused by a run (pause reason 2; code 4)', 'ACCEPT', k_run(2, p_pause => '2'));
SELECT ddl_case('L', 'L13 run: pause reason 4 (no such reason in )', 'REFUSE perennial_workflow_runs_pause_by_state', k_run(2, p_pause => '4'));
SELECT ddl_case('L', 'L13 step: kind 7, a recorded command of a task run', 'ACCEPT', k_step(7, 4, 'task_run_id', 'uuidv7()'));
SELECT ddl_case('L', 'L13 step: kind 7 with two targets', 'REFUSE perennial_workflow_run_steps_reach_record_shape', k_step(7, 4, 'task_run_id, target_workflow_run_id', 'uuidv7(), uuidv7()'));
SELECT ddl_case('L', 'L13 step: kind 10, a reply, started', 'REFUSE perennial_workflow_run_steps_read_reply_shape', k_step(10, 3));
SELECT ddl_case('L', 'L13 step: kind 11, a recorded read, completed', 'ACCEPT', k_step(11, 4));
SELECT ddl_case('L', 'step: a published value, completed with no value', 'REFUSE perennial_workflow_run_steps_succeeded_has_value',
    replace(replace(k_step(8, 4), ', envelope)', ')'), $x$, '\x03'::bytea)$x$, ')'));
SELECT ddl_case('L', 'step: a sleep of a graph, completed with no value', 'REFUSE perennial_workflow_run_steps_succeeded_has_value',
    replace(k_step(5, 4), ' 60, 5, 4, 3, 1,', ' 60, 5, 4, 3, NULL,'));
SELECT ddl_case('L', 'step: a sleep of a durable function, completed: it has no value', 'ACCEPT', k_step(5, 4));
SELECT ddl_case('L', 'step: a task step with a task run, completed: its end row has the value', 'ACCEPT', k_step(1, 4, 'task_run_id', 'uuidv7()'));
SELECT ddl_case('L', 'step: a cancelled sleep with an error', 'REFUSE perennial_workflow_run_steps_cancelled_error_of_child',
    k_step(5, 7, 'outcome_error_code_id, envelope', $x$19, '\x03'::bytea$x$));
SELECT ddl_case('L', 'step: a cancelled child step with the error of its child', 'ACCEPT',
    k_step(4, 7, 'outcome_error_code_id, envelope', $x$19, '\x03'::bytea$x$));
SELECT ddl_case('L', 'L13 step: kind 12, a signal or start, completed with its run', 'ACCEPT', k_step(12, 4, 'target_workflow_run_id', 'uuidv7()'));
SELECT ddl_case('L', 'L13 step: kind 16, a signal, with no target', 'REFUSE perennial_workflow_run_steps_reach_record_shape', k_step(16, 4));
SELECT ddl_case('L', 'L13 step: kind 19, a start, completed with its run', 'ACCEPT', k_step(19, 4, 'target_workflow_run_id', 'uuidv7()'));
SELECT ddl_case('L', 'L13 step: kind 20 (no such kind in )', 'REFUSE perennial_workflow_run_steps_kind_known', k_step(20, 4));
SELECT ddl_case('L', 'L13 inbox: command 6, a pending version move', 'ACCEPT', k_inbox('NULL', 'NULL', 4, '6', 'NULL'));
SELECT ddl_case('L', 'L13 inbox: command 7, the parent''s resume', 'ACCEPT', k_inbox('NULL', 'NULL', 4, '7', 'NULL'));
SELECT ddl_case('L', 'L13 inbox: command 8, the parent''s pause', 'ACCEPT', k_inbox('NULL', 'NULL', 4, '8', 'NULL'));
SELECT ddl_case('L', 'L13 inbox: command 9 (no such command in )', 'REFUSE perennial_workflow_run_inbox_shape_by_kind', k_inbox('NULL', 'NULL', 4, '9', 'NULL'));
SELECT ddl_case('L', 'L13 operator command: kind 6, a version move of a workflow run', 'ACCEPT', k_command('uuidv7()', 'NULL', 'NULL', 'NULL', 6, 1));
SELECT ddl_case('L', 'L13 operator command: kind 6 by a run (a recorded command)', 'ACCEPT', k_command('uuidv7()', 'uuidv7()', 'NULL', '7', 6, 1));
SELECT ddl_case('L', 'L13 operator command: kind 7, a schedule change, by its schedule name id', 'ACCEPT', k_command('NULL', 'NULL', '9001', 'NULL', 7, 1));
SELECT ddl_case('L', 'L13 operator command: kind 8, a schedule remove, by its schedule name id', 'ACCEPT', k_command('NULL', 'NULL', '9001', 'NULL', 8, 1));
SELECT ddl_case('L', 'L13 operator command: kind 7 by a run (a command from a run names a run)', 'REFUSE perennial_operator_commands_issuer', k_command('NULL', 'uuidv7()', '9001', 'NULL', 7, 1));
SELECT ddl_case('L', 'L13 operator command: kind 8 with a uuid subject', 'REFUSE perennial_operator_commands_subject_by_kind', k_command('uuidv7()', 'NULL', 'NULL', 'NULL', 8, 1));
SELECT ddl_case('L', 'L13 operator command: kind 21, a task runs alone, by its task name id', 'ACCEPT', k_command('NULL', 'NULL', '9001', 'NULL', 21, 1));
SELECT ddl_case('L', 'L13 operator command: kind 22, a task shares a process again, by its task name id', 'ACCEPT', k_command('NULL', 'NULL', '9001', 'NULL', 22, 1));
SELECT ddl_case('L', 'L13 operator command: kind 21 by a run (a command from a run names a run)', 'REFUSE perennial_operator_commands_issuer', k_command('NULL', 'uuidv7()', '9001', 'NULL', 21, 1));
SELECT ddl_case('L', 'L13 operator command: kind 22 with a uuid subject', 'REFUSE perennial_operator_commands_subject_by_kind', k_command('uuidv7()', 'NULL', 'NULL', 'NULL', 22, 1));
SELECT ddl_case('L', 'L13 operator command: kind 23 (no such kind in )', 'REFUSE perennial_operator_commands_answer_by_kind', k_command('NULL', 'NULL', '9001', 'NULL', 23, 1));
SELECT ddl_case('L', 'L13 event: kind 8, a version move refused', 'ACCEPT', ddl_event53_sql(8, 'NULL'));
SELECT ddl_case('L', 'L13 event: kind 10, an end hook not started at the depth limit', 'ACCEPT', ddl_event53_sql(10, '1'));
SELECT ddl_case('L', 'L13 event: kind 10, an end hook not started: its REFUSE limit was full (code 2, RUN_LIMIT_FULL)', 'ACCEPT', ddl_event53_sql(10, '2'));
SELECT ddl_case('L', 'L13 event: kind 10 with no cause code', 'REFUSE perennial_workflow_run_events_code_by_kind', ddl_event53_sql(10, 'NULL'));
SELECT ddl_case('L', 'L13 event: kind 10, an end hook not started: its task target is a database step task now (code 3, TARGET_IS_NOT_A_QUEUED_TASK)', 'ACCEPT', ddl_event53_sql(10, '3'));
SELECT ddl_case('L', 'L13 event: kind 10 with cause code 4', 'REFUSE perennial_workflow_run_events_code_by_kind', ddl_event53_sql(10, '4'));
SELECT ddl_case('L', 'L13 event: kind 12 (no such kind in admitted 14 to 32)', 'REFUSE perennial_workflow_run_events_kind_known', ddl_event53_sql(12, 'NULL'));
SELECT ddl_case('L', 'L13 event: kind 11, a signal consumed, with its step', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES (uuidv7(), 1, now(), 4, 11, NULL, 3, '\x01', NULL)$q$);
SELECT ddl_case('L', 'L13 event: kind 11 with no step', 'REFUSE perennial_workflow_run_events_code_by_kind',
    $q$INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES (uuidv7(), 1, now(), NULL, 11, NULL, 3, '\x01', NULL)$q$);
SELECT ddl_case('L', 'L13 event: kind 11 with a code', 'REFUSE perennial_workflow_run_events_code_by_kind',
    $q$INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES (uuidv7(), 1, now(), 4, 11, 1, 3, '\x01', NULL)$q$);
SELECT ddl_case('L', 'L13 event: cause 2, ending by the end window while the due wake-up waited on a paused queue', 'ACCEPT', ddl_event53_sql(1, '2'));
SELECT ddl_case('L', 'L13 event: cause 22, ending by the end window while the run waited for a limit place', 'ACCEPT', ddl_event53_sql(1, '22'));
SELECT ddl_case('L', 'L13 event: cause 23, ending by its run limit''s refusal at its arrival', 'ACCEPT', ddl_event53_sql(1, '23'));
SELECT ddl_case('L', 'L13 event: cause 24, the quarantine lifted by an operator cancel', 'ACCEPT', ddl_event53_sql(1, '24'));
SELECT ddl_case('L', 'L13 event: cause 25, the quarantine lifted by a run cancel', 'ACCEPT', ddl_event53_sql(1, '25'));
SELECT ddl_case('L', 'L13 event: cause 26 (no such cause)', 'REFUSE perennial_workflow_run_events_code_by_kind', ddl_event53_sql(1, '26'));
SELECT ddl_case('L', 'L13 event: cause 6, unblocked by a run', 'ACCEPT', ddl_event53_sql(1, '6'));
SELECT ddl_case('L', 'L13 task run end: seat end 23, the stored input does not decode', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 1, 1, 1, 23, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'L13 task run end: seat end 26 (a wake-up code)', 'REFUSE perennial_task_run_ends_ended_how_known',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 1, 1, 1, 26, NULL, 2, 1, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'L13 task run end: ended_by 8, refused by its run limit at its arrival (cancelled, no attempt)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 34, NULL, 1, NULL, NULL, NULL, NULL, 3, 8, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'L13 task run end: ended_by 8 that failed (a refusal at arrival ends cancelled)', 'REFUSE perennial_task_run_ends_stop_ends_cancelled',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 34, NULL, 1, NULL, NULL, NULL, NULL, 2, 8, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'L13 task run end: ended_by 8 with a final attempt (a run refused at its arrival never began)', 'REFUSE perennial_task_run_ends_refused_never_began',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 34, NULL, 1, 1, 1, 19, NULL, 3, 8, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'task run end: ended_by 9, its stored record could not be read (failed, no attempt)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 34, NULL, 1, NULL, NULL, NULL, NULL, 2, 9, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'task run end: ended_by 9 that is cancelled (a run with an unreadable record ends failed)', 'REFUSE perennial_task_run_ends_unbegun_never_began',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 34, NULL, 1, NULL, NULL, NULL, NULL, 3, 9, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'task run end: ended_by 9 with a final attempt (its last claim never began)', 'REFUSE perennial_task_run_ends_unbegun_never_began',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 34, NULL, 1, 1, 1, 19, NULL, 2, 9, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'task run end: ended_by 10, the database refused each begin (failed, no attempt)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 34, NULL, 1, NULL, NULL, NULL, NULL, 2, 10, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'task run end: ended_by 10 that is cancelled (a run with a refused begin ends failed)', 'REFUSE perennial_task_run_ends_unbegun_never_began',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 34, NULL, 1, NULL, NULL, NULL, NULL, 3, 10, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'L13 task run end: ended_by 11 (no such code)', 'REFUSE perennial_task_run_ends_ended_by_known',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), NULL, NULL, NULL, NULL, 34, NULL, 1, NULL, NULL, NULL, NULL, 3, 11, 1, 1, NULL, NULL, NULL)$q$);
SELECT ddl_case('L', 'L13 wake-up record: seat end 23 (an attempt code)', 'REFUSE perennial_workflow_run_wake_ups_how_known',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 23, NULL, 3, perennial_mint_span_id())$q$);
SELECT ddl_case('L', 'L13 refused fire: cause 2, RUN_LIMIT_FULL', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-07 10:00+00', now(), 9001, 0, 2)$q$);
SELECT ddl_case('L', 'L13 refused fire: cause 3, queue not served for the mode', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-07 11:00+00', now(), 9001, 0, 3)$q$);
SELECT ddl_case('L', 'L13 refused fire: cause 4, value over the registered limit', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-07 12:00+00', now(), 9001, 0, 4)$q$);
SELECT ddl_case('L', 'L13 refused fire: cause 9 (no such code in )', 'REFUSE perennial_schedule_fire_refusals_shape',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-07 13:00+00', now(), 9001, 0, 9)$q$);
SELECT ddl_case('L', 'L13 refused fire: cause 0', 'REFUSE perennial_schedule_fire_refusals_shape',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES ('2026-12-07 14:00+00', now(), 9001, 0, 0)$q$);

-- L14 the end window is a timer of durable function runs only
SELECT ddl_case('L', 'L14 run: a durable function with an end window', 'ACCEPT', k_run(1, p_window => $x$now() + interval '1 hour'$x$));
SELECT ddl_case('L', 'L14 run: a graph with an end window', 'REFUSE perennial_workflow_runs_end_window_shape', k_run(1, 1, $x$now() + interval '1 hour'$x$));
SELECT ddl_case('L', 'L14 run: a graph ended cancelled with no ending and no window', 'REFUSE perennial_workflow_runs_end_window_shape', k_run(9, 1));
SELECT ddl_case('L', 'L14 run: a graph ended cancelled after its ending', 'ACCEPT', k_run(9, 1, p_ending => true));

-- L15: the leaf width rule, greatest(1, ceil(period_days / 16))
SELECT ddl_case('L', 'L15 class: 16 days, 1-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (9101, 2, 1, 16, 1)$q$);
SELECT ddl_case('L', 'L15 class: 17 days, 2-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (9102, 2, 1, 17, 2)$q$);
SELECT ddl_case('L', 'L15 class: 17 days with 1-day leaves', 'REFUSE perennial_retention_classes_shape_by_kind', $q$INSERT INTO perennial_retention_classes VALUES (9103, 2, 1, 17, 1)$q$);
SELECT ddl_case('L', 'L15 class: 365 days, 23-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (9104, 2, 1, 365, 23)$q$);
SELECT ddl_case('L', 'L15 class: 365 days with 1-day leaves (the width)', 'REFUSE perennial_retention_classes_shape_by_kind', $q$INSERT INTO perennial_retention_classes VALUES (9105, 2, 1, 365, 1)$q$);
SELECT ddl_case('L', 'L15 class: 1,824 days, 114-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (9106, 2, 1, 1824, 114)$q$);
SELECT ddl_case('L', 'L15 class: 18,249 days, 1,141-day leaves', 'ACCEPT', $q$INSERT INTO perennial_retention_classes VALUES (9107, 2, 1, 18249, 1141)$q$);
SELECT ddl_case('L', 'L15 range: closed with no xact_id_max', 'ACCEPT',
    $q$INSERT INTO perennial_partition_ranges VALUES ('07000000-0000-0000-0000-000000000000', '08000000-0000-0000-0000-000000000000', now(), NULL, NULL, NULL, 9002, 9001, 2)$q$);
SELECT ddl_case('L', 'L15 range: open with a close time', 'REFUSE perennial_partition_ranges_closed_by_state',
    $q$INSERT INTO perennial_partition_ranges VALUES ('09000000-0000-0000-0000-000000000000', '0a000000-0000-0000-0000-000000000000', now(), NULL, NULL, NULL, 9003, 9001, 1)$q$);
SELECT ddl_case('L', 'L15 range: no column xact_id_max', 'REFUSE undefined_column:xact_id_max',
    $q$INSERT INTO perennial_partition_ranges (xact_id_max) VALUES (1)$q$);
-- Gate (P-1 = B, V7, signal buffer_limit)
SELECT ddl_case('L', 'range: state 5 (pinned) with purged_at set and closed_at NULL', 'ACCEPT',
    $q$INSERT INTO perennial_partition_ranges VALUES ('0b000000-0000-0000-0000-000000000000', '0c000000-0000-0000-0000-000000000000', NULL, now(), NULL, NULL, 9004, 9001, 5)$q$);
SELECT ddl_case('L', 'range: state 5 (pinned) without purged_at', 'REFUSE perennial_partition_ranges_closed_by_state',
    $q$INSERT INTO perennial_partition_ranges VALUES ('0d000000-0000-0000-0000-000000000000', '0e000000-0000-0000-0000-000000000000', NULL, NULL, NULL, NULL, 9005, 9001, 5)$q$);
SELECT ddl_case('L', 'range: state 5 (pinned) with closed_at set', 'REFUSE perennial_partition_ranges_closed_by_state',
    $q$INSERT INTO perennial_partition_ranges VALUES ('0f000000-0000-0000-0000-000000000000', '10000000-0000-0000-0000-000000000000', now(), now(), NULL, NULL, 9006, 9001, 5)$q$);
SELECT ddl_case('L', 'range: state 1 (open) with purged_at set', 'REFUSE perennial_partition_ranges_closed_by_state',
    $q$INSERT INTO perennial_partition_ranges VALUES ('11000000-0000-0000-0000-000000000000', '12000000-0000-0000-0000-000000000000', NULL, now(), NULL, NULL, 9007, 9001, 1)$q$);
SELECT ddl_case('L', 'range: state 2 (closed) keeping purged_at from earlier pin', 'ACCEPT',
    $q$INSERT INTO perennial_partition_ranges VALUES ('13000000-0000-0000-0000-000000000000', '14000000-0000-0000-0000-000000000000', now(), now(), NULL, NULL, 9008, 9001, 2)$q$);
SELECT ddl_case('L', 'signal name: buffer_limit 10000 accepted', 'ACCEPT',
    $q$INSERT INTO perennial_signal_names VALUES (9098, 9001, 10000, 1, 'bg0.sig.max')$q$);
SELECT ddl_case('L', 'signal name: buffer_limit 10001 refused', 'REFUSE perennial_signal_names_buffer_range',
    $q$INSERT INTO perennial_signal_names VALUES (9099, 9001, 10001, 1, 'bg0.sig.over')$q$);
SELECT ddl_case('L', 'signal name: match_key_rule 3 refused', 'REFUSE perennial_signal_names_match_key_rule_known',
    $q$INSERT INTO perennial_signal_names VALUES (9099, 9001, 1, 3, 'bg0.sig.rule')$q$);
SELECT ddl_case('L', 'V7 quarantine_detail: 65,536 bytes accepted', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, started_at, due_at, workflow_version_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, quarantine_reason, quarantine_detail, quarantine_event_seq, quarantined_at, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, origin, retention_class_id, input, state_change_seq, run_trace_id, run_span_id) SELECT u, u, u, now(), now(), 2, 0, 0, 1, 1, 0, 3, 1, decode(repeat('ab', 65536), 'hex'), 99001, now(), 2, 0, 1, 0, 0, 1, 1, 3, '\x00'::bytea, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$q$);
SELECT ddl_case('L', 'V7 quarantine_detail: 65,537 bytes refused', 'REFUSE perennial_workflow_runs_quarantine_detail_length',
    $q$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, started_at, due_at, workflow_version_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, quarantine_reason, quarantine_detail, quarantine_event_seq, quarantined_at, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, origin, retention_class_id, input, state_change_seq, run_trace_id, run_span_id) SELECT u, u, u, now(), now(), 2, 0, 0, 1, 1, 0, 3, 1, decode(repeat('ab', 65537), 'hex'), 99002, now(), 2, 0, 1, 0, 0, 1, 1, 3, '\x00'::bytea, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$q$);
SELECT ddl_case('L', 'V7 quarantine_detail: empty bytea refused', 'REFUSE perennial_workflow_runs_quarantine_detail_length',
    $q$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, started_at, due_at, workflow_version_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, quarantine_reason, quarantine_detail, quarantine_event_seq, quarantined_at, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, origin, retention_class_id, input, state_change_seq, run_trace_id, run_span_id) SELECT u, u, u, now(), now(), 2, 0, 0, 1, 1, 0, 3, 1, ''::bytea, 99003, now(), 2, 0, 1, 0, 0, 1, 1, 3, '\x00'::bytea, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$q$);

-- L16: the feed tables
CREATE FUNCTION l_group(p_count int, p_kind int DEFAULT 1, p_data_bytes int DEFAULT 0, p_reason_bytes int DEFAULT 0) RETURNS text
LANGUAGE sql AS $$
SELECT format($f$INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
    VALUES (pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), %s,
    (SELECT string_agg(perennial_feed_event(%s::smallint, uuidv7(), NULL, 1::smallint, 1::smallint, 0::bigint, now(),
        %s, %s), ''::bytea) FROM generate_series(1, %s)))$f$,
    p_count, p_kind,
    CASE WHEN p_data_bytes > 0 THEN format($x$decode(repeat('ab', %s), 'hex')$x$, p_data_bytes) ELSE 'NULL' END,
    CASE WHEN p_reason_bytes > 0 THEN format($x$repeat('r', %s)$x$, p_reason_bytes) ELSE 'NULL' END,
    p_count)
$$;
SELECT ddl_case('L', 'L16 feed group: one event (a task run sent, packed bytea)', 'ACCEPT', l_group(1, 1));
SELECT ddl_case('L', 'L16 feed group: ten events (task runs ended, packed bytea)', 'ACCEPT', l_group(10, 2));
SELECT ddl_case('L', 'L16 feed group: event_count 0', 'REFUSE perennial_feed_pending_shape',
    $q$INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) VALUES (1, 1, 0, ''::bytea)$q$);
SELECT ddl_case('L', 'L16 feed group: event_count 1,001', 'REFUSE perennial_feed_pending_shape', l_group(1001, 1));
SELECT ddl_case('L', 'L16 feed group: events shorter than 58 * event_count (57 bytes for 1 event)', 'REFUSE perennial_feed_pending_shape',
    $q$INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) VALUES (1, 1, 1, decode(repeat('ab', 57), 'hex'))$q$);
SELECT ddl_case('L', 'L16 feed group: events longer than 2,106 * event_count (2,107 bytes for 1 event)', 'REFUSE perennial_feed_pending_shape',
    $q$INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) VALUES (1, 1, 1, decode(repeat('ab', 2107), 'hex'))$q$);
SELECT ddl_case('L', 'L16 feed group: one event with 1,024-byte data and 1,024-byte reason (2,106 bytes total)', 'ACCEPT',
    l_group(1, 8, 1024, 1024));
SELECT ddl_case('L', 'L16 feed group: one event over maximum packed size (1,024-byte data + 1,025-byte reason = 2,107 bytes)', 'REFUSE perennial_feed_pending_shape',
    l_group(1, 8, 1024, 1025));
SELECT ddl_case('L', 'L16 feed group: no column kinds (packed bytea = B replaces parallel arrays)', 'REFUSE undefined_column:kinds',
    $q$INSERT INTO perennial_feed_pending (kinds) VALUES ('{1}')$q$);
SELECT ddl_case('L', 'L16 feed counter: the first row', 'ACCEPT', $q$INSERT INTO perennial_feed_counter VALUES (1, 1, 0, '{}', '-infinity') ON CONFLICT ((true)) DO NOTHING$q$);
SELECT ddl_case('L', 'L16 feed counter: a second row', 'REFUSE perennial_feed_counter_one_row', $q$INSERT INTO perennial_feed_counter VALUES (1, 1, 0, '{}', '-infinity')$q$);
SELECT ddl_case('L', 'L16 feed counter: dropped_below above next_position', 'REFUSE perennial_feed_counter_positions',
    $q$UPDATE perennial_feed_counter SET dropped_below = 5, next_position = 4$q$);
SELECT ddl_case('L', 'L16 feed counter: next_position 0', 'REFUSE perennial_feed_counter_positions',
    $q$UPDATE perennial_feed_counter SET next_position = 0$q$);
SELECT ddl_case('L', 'L16 feed leaf: attached', 'ACCEPT', $q$INSERT INTO perennial_feed_leaves VALUES (1, 1000001, NULL, 1)$q$);
SELECT ddl_case('L', 'L16 feed leaf: an upper bound below its lower bound', 'REFUSE perennial_feed_leaves_shape',
    $q$INSERT INTO perennial_feed_leaves VALUES (2000001, 1000001, NULL, 1)$q$);
SELECT ddl_case('L', 'L16 feed leaf: dropped with no drop time', 'REFUSE perennial_feed_leaves_shape',
    $q$INSERT INTO perennial_feed_leaves VALUES (3000001, 4000001, NULL, 3)$q$);
SELECT ddl_case('L', 'L16 feed leaf: state 4', 'REFUSE perennial_feed_leaves_shape',
    $q$INSERT INTO perennial_feed_leaves VALUES (5000001, 6000001, now(), 4)$q$);
SELECT ddl_case('L', 'L16 feed sequencer: the pending groups move with dense positions', 'ACCEPT',
    $q$DO $d$ DECLARE v_moved integer; BEGIN
        SELECT moved INTO v_moved FROM perennial_feed_sequence(1000, 1000000, false);
        IF v_moved < 2 OR (SELECT count(*) FROM perennial_feed_pending) <> 0
           OR (SELECT max(position) - min(position) + 1 <> count(*) FROM perennial_feed_events)
           OR (SELECT next_position - 1 FROM perennial_feed_counter) <> (SELECT max(position) FROM perennial_feed_events) THEN
            RAISE check_violation USING CONSTRAINT = 'l16_sequencer_positions';
        END IF;
    END $d$$q$);
SELECT ddl_case('L', 'L16 no xact_id on a signal (it is no feed source)', 'REFUSE undefined_column:xact_id',
    $q$INSERT INTO perennial_workflow_run_signals (xact_id) VALUES (1)$q$);
SELECT ddl_case('L', 'L16 no BRIN feed index on the task runs', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF EXISTS (SELECT 1 FROM pg_class WHERE relname IN ('perennial_task_runs_feed', 'perennial_task_run_ends_feed',
                   'perennial_workflow_runs_feed', 'perennial_workflow_run_events_feed')
                   AND relnamespace = current_schema()::regnamespace) THEN
            RAISE check_violation USING CONSTRAINT = 'l16_feed_index_left';
        END IF;
    END $d$$q$);

-- L17: the attempt queue and the wake-up queue (their own CHECKs; parts A to K carry the cases)
SELECT ddl_case('L', 'L17 wake-up entry: state 3 (begun is an attempt state)', 'REFUSE perennial_wake_up_queue_state_known',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, route_id, priority, state, retention_class_id) VALUES (uuidv7(), now(), 1, 50, 3, 3)$q$);
SELECT ddl_case('L', 'L17 wake-up entry: waiting with a deadline (only state 6 holds one)', 'REFUSE perennial_wake_up_queue_deadline_by_state',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, deadline, route_id, priority, state, retention_class_id) VALUES (uuidv7(), now(), now(), 1, 50, 1, 3)$q$);
SELECT ddl_case('L', 'L17 wake-up entry: no column lease_until (a wake-up has no lease)', 'REFUSE undefined_column:lease_until',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, lease_until) VALUES (uuidv7(), now())$q$);
SELECT ddl_case('L', 'L17 wake-up entry: claimed, holding a queue permit', 'ACCEPT',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, claim_generation, route_id, worker_id, priority, state, retention_class_id, queue_stripe) VALUES (uuidv7(), now(), now(), 7, 1, 7, 50, 2, 3, 1)$q$);
SELECT ddl_case('L', 'L17 wake-up entry: waiting, holding a queue permit', 'REFUSE perennial_wake_up_queue_permits_only_when_claimed',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, route_id, priority, state, retention_class_id, queue_stripe) VALUES (uuidv7(), now(), 1, 50, 1, 3, 1)$q$);
SELECT ddl_case('L', 'L17 attempt entry: no task name', 'REFUSE not_null:task_name_id',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), now(), 1, 50, 1, 1, 0, 1, 0, 1)$q$);
SELECT ddl_case('L', 'L17 attempt entry: no column kind', 'REFUSE undefined_column:kind',
    $q$INSERT INTO perennial_attempt_queue (kind) VALUES (1)$q$);
SELECT ddl_case('L', 'L17 the queue entry parent is gone', 'REFUSE undefined_table:perennial_queue_entries',
    $q$INSERT INTO perennial_queue_entries (subject_id) VALUES (uuidv7())$q$);
SELECT ddl_case('L', 'L17 no index of LiveTaskRuns', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid
                   WHERE c.relname = 'perennial_attempt_queue' AND c.relnamespace = current_schema()::regnamespace
                     AND pg_get_indexdef(i.indexrelid) LIKE '%task_name_id%') THEN
            RAISE check_violation USING CONSTRAINT = 'l17_live_index_left';
        END IF;
    END $d$$q$);
SELECT ddl_case('L', 'L17 the exclusive lease table is gone', 'REFUSE undefined_table:perennial_exclusive_leases',
    $q$INSERT INTO perennial_exclusive_leases (lease_name) VALUES ('x')$q$);

-- L18: the lowest target version of a wait edge (edge kind 1 to a workflow only; 1 or more)
SELECT ddl_case('L', 'L18 wait edge: kind 1 to a workflow, lowest target version 1', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9001, 9002, 1, 2, 1)$q$);
SELECT ddl_case('L', 'L18 wait edge: kind 1 to a workflow, lowest target version 3', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9001, 9, 1, 2, 3)$q$);
SELECT ddl_case('L', 'L18 wait edge: kind 1 to a workflow with no lowest target version', 'REFUSE perennial_workflow_version_waits_lowest_version_shape',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9001, 1, 1, 2, NULL)$q$);
SELECT ddl_case('L', 'L18 wait edge: kind 2 to a workflow with a lowest target version', 'REFUSE perennial_workflow_version_waits_lowest_version_shape',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9001, 1, 2, 2, 1)$q$);
SELECT ddl_case('L', 'L18 wait edge: kind 1 to a task name with a lowest target version', 'REFUSE perennial_workflow_version_waits_lowest_version_shape',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9001, 1, 1, 1, 1)$q$);
SELECT ddl_case('L', 'L18 wait edge: kind 1 to a workflow, lowest target version 0', 'REFUSE perennial_workflow_version_waits_lowest_version_shape',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9001, 1, 1, 2, 0)$q$);

-- L19: perennial_limit_wait_cycle follows the edges of the source versions only (the versions that a worker
-- serves); an edge of kind 1 to a workflow reaches the versions at or above its
-- lowest target version. Each check looks for one named pair in the result (other rows of this check can add pairs).
SELECT ddl_case('L', 'L19 run limit 9201 (l.cycle.own)', 'ACCEPT', $q$INSERT INTO perennial_run_limits VALUES (9201, 5, NULL, 1, 'l.cycle.own', NULL, 1, 1)$q$);
SELECT ddl_case('L', 'L19 run limit 9202 (l.cycle.lowest)', 'ACCEPT', $q$INSERT INTO perennial_run_limits VALUES (9202, 5, NULL, 1, 'l.cycle.lowest', NULL, 1, 1)$q$);
SELECT ddl_case('L', 'L19 workflow 9201', 'ACCEPT', $q$INSERT INTO perennial_workflows VALUES (9201, 2, 'l.cycle.own.workflow')$q$);
SELECT ddl_case('L', 'L19 workflow 9202 (the parent)', 'ACCEPT', $q$INSERT INTO perennial_workflows VALUES (9202, 2, 'l.cycle.parent')$q$);
SELECT ddl_case('L', 'L19 workflow 9203 (the child)', 'ACCEPT', $q$INSERT INTO perennial_workflows VALUES (9203, 2, 'l.cycle.child')$q$);
SELECT ddl_case('L', 'L19 version 9201: version 1 of workflow 9201, limit 9201, scope 1', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9201, 9201, NULL, 9201, 9001, 50, 1, 2, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L19 wait edge: version 9201 waits for the end of a run of its own workflow (kind 2)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9201, 9201, 2, 2, NULL)$q$);
SELECT ddl_case('L', 'L19 the newest version 9201 that no worker serves: not a source, no cycle', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF position('l.cycle.own -> l.cycle.own' IN coalesce(perennial_limit_wait_cycle(), '')) > 0 THEN
            RAISE check_violation USING CONSTRAINT = 'l19_unserved_newest_version_followed';
        END IF;
    END $d$$q$);
SELECT ddl_case('L', 'L19 version 9202: version 2 of workflow 9201, no limit, no edges', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9202, 9201, NULL, NULL, 9001, 50, 2, 2, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L19 version 9201 is not the newest and no worker serves it: not a source, no cycle', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF position('l.cycle.own -> l.cycle.own' IN coalesce(perennial_limit_wait_cycle(), '')) > 0 THEN
            RAISE check_violation USING CONSTRAINT = 'l19_old_version_followed';
        END IF;
    END $d$$q$);
SELECT ddl_case('L', 'L19 worker 9001 serves version 9201', 'ACCEPT',
    $q$INSERT INTO perennial_worker_workflow_versions VALUES (9201, 9001)$q$);
SELECT ddl_case('L', 'L19 a served version is a source: the cycle l.cycle.own -> l.cycle.own again', 'ACCEPT',
    $q$DO $d$ BEGIN
        IF position('l.cycle.own -> l.cycle.own' IN coalesce(perennial_limit_wait_cycle(), '')) = 0 THEN
            RAISE check_violation USING CONSTRAINT = 'l19_served_source_cycle_not_found';
        END IF;
    END $d$$q$);
SELECT ddl_case('L', 'L19 the reap of the worker deletes its served version: no cycle', 'ACCEPT',
    $q$DO $d$ BEGIN
        DELETE FROM perennial_worker_workflow_versions WHERE workflow_version_id = 9201 AND worker_id = 9001;
        IF position('l.cycle.own -> l.cycle.own' IN coalesce(perennial_limit_wait_cycle(), '')) > 0 THEN
            RAISE check_violation USING CONSTRAINT = 'l19_reaped_version_followed';
        END IF;
    END $d$$q$);
SELECT ddl_case('L', 'L19 version 9203: version 1 of workflow 9203 (the child), limit 9202, scope 1', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9203, 9203, NULL, 9202, 9001, 50, 1, 2, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L19 version 9204: version 2 of workflow 9203 (the child), no limit', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9204, 9203, NULL, NULL, 9001, 50, 2, 2, NULL, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L19 version 9205: version 1 of workflow 9202 (the parent), limit 9202, scope 1', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9205, 9202, NULL, 9202, 9001, 50, 1, 2, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L19 wait edge: version 9205 creates child runs of workflow 9203 from version 2 (kind 1, lowest 2)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9205, 9203, 1, 2, 2)$q$);
SELECT ddl_case('L', 'L19 a kind 1 edge with lowest target version 2 does not reach version 1 of the target: no cycle', 'ACCEPT',
    $q$DO $d$ BEGIN
        INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id) VALUES (9205, 9001);
        IF position('l.cycle.lowest -> l.cycle.lowest' IN coalesce(perennial_limit_wait_cycle(), '')) > 0 THEN
            RAISE check_violation USING CONSTRAINT = 'l19_version_below_lowest_reached';
        END IF;
    END $d$$q$);
SELECT ddl_case('L', 'L19 version 9206: version 2 of workflow 9202 (the parent), limit 9202, scope 1', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_versions VALUES (9206, 9202, NULL, 9202, 9001, 50, 2, 2, 1, 2, NULL, NULL, perennial_now(), 3)$q$);
SELECT ddl_case('L', 'L19 wait edge: version 9206 creates child runs of workflow 9203 from version 1 (kind 1, lowest 1)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (9206, 9203, 1, 2, 1)$q$);
SELECT ddl_case('L', 'L19 a kind 1 edge with lowest target version 1 reaches version 1 of the target (scope 1, not tree-safe): the cycle l.cycle.lowest -> l.cycle.lowest', 'ACCEPT',
    $q$DO $d$ BEGIN
        INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id) VALUES (9206, 9001);
        IF position('l.cycle.lowest -> l.cycle.lowest' IN coalesce(perennial_limit_wait_cycle(), '')) = 0 THEN
            RAISE check_violation USING CONSTRAINT = 'l19_version_at_lowest_not_reached';
        END IF;
    END $d$$q$);

-- L20: lifted bounds and Once.forever checks
-- attempt / max_attempts up to smallint max 32,767 (superseded attempts up to 32,766)
SELECT ddl_case('L', 'L20 attempt_queue: attempt 32,767', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id)
       VALUES (uuidv7(), now(), 1, 1, 50, 1, 32767, 0, 1, 0, 1)$q$);
SELECT ddl_case('L', 'L20 attempt_queue: attempt 0 refused', 'REFUSE perennial_attempt_queue_attempt_shape',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id)
       VALUES (uuidv7(), now(), 1, 1, 50, 1, 0, 0, 1, 0, 1)$q$);
SELECT ddl_case('L', 'attempt_queue: a negative count of failed begins', 'REFUSE perennial_attempt_queue_failed_begins_range',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, failed_begins, retention_class_id)
       VALUES (uuidv7(), now(), 1, 1, 50, 1, 1, 0, 1, 0, -1, 1)$q$);
SELECT ddl_case('L', 'attempt_queue: the entry of a step names its step', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, step_seq)
       VALUES (uuidv7(), uuidv7(), now(), 1, 1, 50, 1, 1, 0, 4, 0, 1, 7)$q$);
SELECT ddl_case('L', 'attempt_queue: the entry of a step with no step number', 'REFUSE perennial_attempt_queue_step_by_origin',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, step_seq)
       VALUES (uuidv7(), uuidv7(), now(), 1, 1, 50, 1, 1, 0, 4, 0, 1, NULL)$q$);
SELECT ddl_case('L', 'attempt_queue: the entry of a send with a step number', 'REFUSE perennial_attempt_queue_step_by_origin',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, step_seq)
       VALUES (uuidv7(), NULL, now(), 1, 1, 50, 1, 1, 0, 1, 0, 1, 7)$q$);
SELECT ddl_case('L', 'attempt_queue: the entry of a step hook with a step number', 'REFUSE perennial_attempt_queue_step_by_origin',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, step_seq)
       VALUES (uuidv7(), uuidv7(), now(), 1, 1, 50, 1, 1, 0, 5, 0, 1, 7)$q$);
SELECT ddl_case('L', 'L20 task_runs: max_attempts 32,767', 'ACCEPT',
    $q$INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input)
       VALUES (uuidv7(), uuidv7(), now(), now(), 1, 1, 1, 50, 32767, 1, 1, 1, '\x00')$q$);
SELECT ddl_case('L', 'L20 task_runs: max_attempts 0 refused', 'REFUSE perennial_task_runs_max_attempts_range',
    $q$INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input)
       VALUES (uuidv7(), uuidv7(), now(), now(), 1, 1, 1, 50, 0, 1, 1, 1, '\x00')$q$);
SELECT ddl_case('L', 'L20 task_run_ends: final_attempt 32,767', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 32767, 1, 19, NULL, 1, 1, 1, 1, NULL, '\x01', NULL)$q$);
SELECT ddl_case('L', 'L20 task_run_ends: final_attempt 0 refused', 'REFUSE perennial_task_run_ends_attempt_range',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 0, 1, 19, NULL, 1, 1, 1, 1, NULL, '\x01', NULL)$q$);
SELECT ddl_case('L', 'L20 task_run_output: attempt 32,767', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1024, 1, 32767, 1, 1, '\x01')$q$);
SELECT ddl_case('L', 'L20 task_run_output: attempt 0 refused', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1024, 1, 0, 1, 1, '\x01')$q$);
SELECT ddl_case('L', 'L20 task_run_published_values: attempt 32,767', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_published_values VALUES (uuidv7(), now(), 7, 9001, 1, 32767, 1, '\x01')$q$);
SELECT ddl_case('L', 'L20 task_run_published_values: attempt 0 refused', 'REFUSE perennial_task_run_published_values_shape',
    $q$INSERT INTO perennial_task_run_published_values VALUES (uuidv7(), now(), 7, 9001, 1, 0, 1, '\x01')$q$);
SELECT ddl_case('L', 'L20 superseded_attempts: attempt 32,766', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 4, NULL, 32766, 1, 19, NULL, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('L', 'L20 superseded_attempts: attempt 32,767 refused (max superseded is 32,766)', 'REFUSE perennial_task_run_superseded_attempts_attempt_range',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 4, NULL, 32767, 1, 19, NULL, 1, 1, NULL, NULL)$q$);
SELECT ddl_case('L', 'L20 superseded_attempts: attempt 0 refused', 'REFUSE perennial_task_run_superseded_attempts_attempt_range',
    $q$INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 4, NULL, 0, 1, 19, NULL, 1, 1, NULL, NULL)$q$);
-- place_reuse_after > 0 (1-day cap dropped)
SELECT ddl_case('L', 'L20 run_limits: place_reuse_after 7 days', 'ACCEPT',
    $q$INSERT INTO perennial_run_limits VALUES (9250, 5, interval '7 days', 1, 'l20.weekly', NULL, 1, 1, 1)$q$);
SELECT ddl_case('L', 'L20 run_limits: negative place_reuse_after refused', 'REFUSE perennial_run_limits_reuse_range',
    $q$INSERT INTO perennial_run_limits VALUES (9251, 5, interval '-1 second', 1, 'l20.neg', NULL, 1, 1, 1)$q$);
-- Once.keep >= 0 + Once.forever (keep NULL, expires_at = 'infinity' on end)
SELECT ddl_case('L', 'L20 key: Once.forever open (keep NULL, expires_at NULL)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, NULL, 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L20 key: Once.forever ended (keep NULL, expires_at infinity)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), 'infinity'::timestamptz, NULL, 2, 2, 1)$q$);
SELECT ddl_case('L', 'L20 key: Once.forever ended without expiry refused', 'REFUSE perennial_idempotency_keys_expiry_by_state',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, NULL, 1, 2, 1)$q$);
SELECT ddl_case('L', 'L20 key: Once.forever open with infinity expiry refused', 'REFUSE perennial_idempotency_keys_expiry_by_state',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), 'infinity'::timestamptz, NULL, 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L20 key: keep 365 days accepted', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '365 days', 1, 1, NULL)$q$);
SELECT ddl_case('L', 'L20 key: negative keep (-1 microsecond) refused', 'REFUSE perennial_idempotency_keys_keep_range',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), NULL, interval '-0.000001 second', 1, 1, NULL)$q$);
-- live output bytes_through bigint, drop 10,000 chunk & 16 MiB attempt caps, keep 64 KiB chunk cap
SELECT ddl_case('L', 'L20 output: bytes_through > int4 max (5 GiB) and seq 100,000 accepted', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 5368709120, 100000, 1, 1, 1, '\x01')$q$);
SELECT ddl_case('L', 'L20 output: negative bytes_through refused', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), -1, 1, 1, 1, 1, '\x01')$q$);
SELECT ddl_case('L', 'L20 output: seq 0 refused', 'REFUSE perennial_task_run_output_shape',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1, 0, 1, 1, 1, '\x01')$q$);
-- hook deadline_length > 0 (30-day cap dropped)
SELECT ddl_case('L', 'L20 hook_targets: deadline_length 365 days accepted', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (9250, 1, NULL, interval '365 days', 1, 1)$q$);
-- schedule deadline_after > 0, catch_up >= 1
SELECT ddl_case('L', 'L20 schedule_names seed 9250/9251', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_names VALUES (9250, 'l20.sched.ok'), (9251, 'l20.sched.neg')$q$);
SELECT ddl_case('L', 'L20 schedule_definitions: deadline_after 730 days and catch_up 1,000,000 accepted', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (9250, NULL, uuidv7(), now(), interval '730 days', 1, NULL, NULL, 1000000, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_case('L', 'L20 schedule_definitions: negative deadline_after refused', 'REFUSE perennial_schedule_definitions_shape',
    $q$INSERT INTO perennial_schedule_definitions VALUES (9251, NULL, uuidv7(), now(), interval '-1 second', 1, NULL, NULL, 1, NULL, 1, 1, 1, '\x00', '0 * * * *', 'UTC', 'set')$q$);
-- feed reader max_lag >= 1 minute (30-day cap dropped)
SELECT ddl_case('L', 'L20 feed_readers: max_lag 365 days accepted', 'ACCEPT',
    $q$INSERT INTO perennial_feed_readers VALUES (9250, 0, now(), interval '365 days', 'l20-reader-year')$q$);
SELECT ddl_case('L', 'L20 feed_readers: max_lag 59 seconds refused', 'REFUSE perennial_feed_readers_max_lag_range',
    $q$INSERT INTO perennial_feed_readers VALUES (9251, 0, now(), interval '59 seconds', 'l20-reader-short')$q$);

SELECT 'DDLSUM cases=' || count(*) || ' pass=' || count(*) FILTER (WHERE pass) || ' fail=' || count(*) FILTER (WHERE NOT pass)
    || ' partA=' || count(*) FILTER (WHERE part = 'A' AND pass) || '/' || count(*) FILTER (WHERE part = 'A')
    || ' partB=' || count(*) FILTER (WHERE part = 'B' AND pass) || '/' || count(*) FILTER (WHERE part = 'B')
    || ' partC=' || count(*) FILTER (WHERE part = 'C' AND pass) || '/' || count(*) FILTER (WHERE part = 'C')
    || ' partD=' || count(*) FILTER (WHERE part = 'D' AND pass) || '/' || count(*) FILTER (WHERE part = 'D')
    || ' partE=' || count(*) FILTER (WHERE part = 'E' AND pass) || '/' || count(*) FILTER (WHERE part = 'E')
    || ' partF=' || count(*) FILTER (WHERE part = 'F' AND pass) || '/' || count(*) FILTER (WHERE part = 'F')
    || ' partG=' || count(*) FILTER (WHERE part = 'G' AND pass) || '/' || count(*) FILTER (WHERE part = 'G')
    || ' partH=' || count(*) FILTER (WHERE part = 'H' AND pass) || '/' || count(*) FILTER (WHERE part = 'H')
    || ' partI=' || count(*) FILTER (WHERE part = 'I' AND pass) || '/' || count(*) FILTER (WHERE part = 'I')
    || ' partJ=' || count(*) FILTER (WHERE part = 'J' AND pass) || '/' || count(*) FILTER (WHERE part = 'J')
    || ' partK=' || count(*) FILTER (WHERE part = 'K' AND pass) || '/' || count(*) FILTER (WHERE part = 'K')
    || ' partL=' || count(*) FILTER (WHERE part = 'L' AND pass) || '/' || count(*) FILTER (WHERE part = 'L')
FROM ddl_results WHERE part IN ('A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L');
-- every failed case, so a run shows what failed
SELECT 'DDLFAIL ' || part || ' | ' || name || ' | expected ' || expected || ' | got ' || got || ' ' || detail
FROM ddl_results WHERE NOT pass AND part IN ('A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L') ORDER BY n;

-- Row bytes of rows that and add or change, measured on rows in the tables (pg_column_size of the whole row).
\echo '== row bytes of changed and new rows (measured on stored rows)'
TRUNCATE perennial_attempt_queue, perennial_wake_up_queue, perennial_task_run_ends, perennial_task_run_superseded_attempts,
    perennial_task_runs, perennial_workflow_runs, perennial_caller_commands CASCADE;
SELECT ddl_case('W', 'w1', 'ACCEPT', ddl_entry_sql(1, 1, 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('W', 'w2', 'ACCEPT', ddl_entry_sql(1, 2, $x$now() + interval '60 seconds'$x$, 'NULL', '1'));
SELECT ddl_case('W', 'w3', 'ACCEPT', ddl_entry_sql(1, 3, $x$now() + interval '60 seconds'$x$, 'NULL', '1', '4', true));
SELECT ddl_case('W', 'w4', 'ACCEPT', ddl_entry_sql(1, 4, 'NULL', 'now()', 'NULL', '4', true));
SELECT ddl_case('W', 'w5', 'ACCEPT', ddl_entry_sql(2, 2, 'NULL', 'NULL', 'NULL'));
SELECT CASE WHEN state = 1 THEN 'attempt entry: waiting plain attempt (no kind column)'
            WHEN state = 2 THEN 'attempt entry: claimed plain attempt with lease, claim time and one queue permit'
            WHEN state = 3 THEN 'attempt entry: begun step attempt with claim time, its lease end and one queue permit'
            ELSE 'attempt entry: parked step attempt' END AS row, pg_column_size(e.*) AS bytes
FROM perennial_attempt_queue e ORDER BY state;
SELECT 'wake-up entry: claimed wake-up with its claim time (dedicated table)' AS row, pg_column_size(e.*) AS bytes
FROM perennial_wake_up_queue e;
INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, decode(repeat('cd', 100), 'hex'), NULL);
SELECT 'task run end: completed, 100-byte result, with claim time and claims' AS row, pg_column_size(e.*) AS bytes
FROM perennial_task_run_ends e;
INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 4, NULL, 1, 1, 19, NULL, 1, 1, repeat('x', 100), NULL);
SELECT 'superseded attempt: 100-byte message, with claim time and claims' AS row, pg_column_size(a.*) AS bytes
FROM perennial_task_run_superseded_attempts a;
INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input, trace_carrier, schedule_name_id, hook_index, key_text, sent_by_workflow_run_id, limit_key_digest, sent_by_step_seq, run_limit_id)
VALUES (uuidv7(), NULL, uuidv7(), NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, 1, 1, 1, NULL, 50, 3, 1, 1, 1, decode(repeat('ab', 200), 'hex'), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
SELECT 'task run: plain, 200-byte input, with due_at' AS row, pg_column_size(t.*) AS bytes FROM perennial_task_runs t;
SELECT ddl_case('W', 'w6', 'ACCEPT',
    ddl_run_sql(3, 'NULL', '1', 'NULL', 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT 'workflow run: durable, quarantined (quarantine_event_seq, quarantined_at, wake_up_placement), 1-byte input and detail' AS row, pg_column_size(r.*) AS bytes
FROM perennial_workflow_runs r;
-- final review: workflow run rows in their common states, with the model input of 200 bytes
TRUNCATE perennial_workflow_runs;
SELECT ddl_case('W', 'w7 graph run, active, running wake-up', 'ACCEPT', $q$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, wake_up_span_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id) SELECT u, u, NULL, u, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 7, now(), 1, 1, NULL, 10, 0, 1, NULL, NULL, 1, 1, NULL, NULL, NULL, NULL, 1, NULL, NULL, NULL, 1, 0, 2, 0, 0, 1, 1, 1, NULL, NULL, 3, decode(repeat('ab', 200), 'hex'), NULL, NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$q$);
SELECT ddl_case('W', 'w7 graph run, active, running wake-up', 'ACCEPT', $q$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, wake_up_span_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id) SELECT u, u, NULL, u, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 7, now(), 1, 1, NULL, 10, 0, 1, NULL, NULL, 1, 1, NULL, NULL, NULL, NULL, 1, NULL, NULL, NULL, 1, 0, 2, 0, 0, 1, 1, 1, NULL, NULL, 3, decode(repeat('ab', 200), 'hex'), NULL, NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$q$);
SELECT ddl_case('W', 'w9 durable run, completed, 100-byte result', 'ACCEPT', $q$INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id) SELECT u, u, NULL, u, NULL, NULL, NULL, NULL, NULL, NULL, NULL, now(), now(), now(), NULL, NULL, NULL, NULL, NULL, NULL, 1, 9, NULL, 2, NULL, NULL, 0, 0, 2, 1, 0, NULL, NULL, NULL, NULL, NULL, 7, NULL, NULL, NULL, 2, 0, 1, 0, 0, 1, NULL, 1, NULL, NULL, 3, decode(repeat('ab', 200), 'hex'), decode(repeat('cd', 100), 'hex'), NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id() FROM (SELECT uuidv7() AS u) s$q$);
-- trace hierarchy span facts: zero ids, a wake-up span id outside a running wake-up, and a carrier over the bound
SELECT ddl_case('W', 'workflow run: run_trace_id all zero', 'REFUSE perennial_workflow_runs_run_trace_nonzero',
    $q$UPDATE perennial_workflow_runs SET run_trace_id = '00000000-0000-0000-0000-000000000000' WHERE form = 1 AND state = 1$q$);
SELECT ddl_case('W', 'workflow run: run_span_id zero', 'REFUSE perennial_workflow_runs_run_span_nonzero',
    $q$UPDATE perennial_workflow_runs SET run_span_id = 0 WHERE form = 1 AND state = 1$q$);
SELECT ddl_case('W', 'workflow run: wake_up_span_id zero during a wake-up', 'REFUSE perennial_workflow_runs_wake_up_span_shape',
    $q$UPDATE perennial_workflow_runs SET wake_up_span_id = 0 WHERE form = 1 AND state = 1 AND wake_up_state = 2$q$);
SELECT ddl_case('W', 'workflow run: wake_up_span_id absent during a wake-up', 'REFUSE perennial_workflow_runs_wake_up_span_shape',
    $q$UPDATE perennial_workflow_runs SET wake_up_span_id = NULL WHERE form = 1 AND state = 1 AND wake_up_state = 2$q$);
SELECT ddl_case('W', 'workflow run: wake_up_span_id set without a running wake-up', 'REFUSE perennial_workflow_runs_wake_up_span_shape',
    $q$UPDATE perennial_workflow_runs SET wake_up_state = 1, wake_up_generation = NULL, wake_up_began_at = NULL, wake_up_worker_id = NULL, wake_up_span_id = 1 WHERE form = 1 AND state = 1$q$);
SELECT ddl_case('W', 'workflow run: trace carrier over 4096 bytes', 'REFUSE perennial_workflow_runs_trace_carrier_length',
    $q$UPDATE perennial_workflow_runs SET trace_id = uuidv7(), trace_carrier = repeat('a', 4097) WHERE form = 1 AND state = 1$q$);
SELECT ddl_case('W', 'wake-up fact: span_id zero', 'REFUSE perennial_workflow_run_wake_ups_span_id_nonzero',
    $q$INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 0, NULL, 10, NULL, 3, 0)$q$);
SELECT CASE WHEN form = 1 THEN 'workflow run: graph, active, a running wake-up, 200-byte input'
            WHEN state = 1 THEN 'workflow run: durable, active, a running wake-up, 200-byte input'
            ELSE 'workflow run: durable, completed, 200-byte input, 100-byte result' END AS row,
       pg_column_size(r.*) AS bytes
FROM perennial_workflow_runs r ORDER BY form, state;
-- closing edits: an inline step, started, with and without the live facts of an attempt in flight
TRUNCATE perennial_workflow_run_steps;
SELECT ddl_case('W', 'w10 inline step, started, an attempt in flight', 'ACCEPT',
    ddl_inline_step_sql(2, 3, 'NULL', 'now()', 'now()', '9'));
SELECT ddl_case('W', 'w11 inline step, started, no attempt in flight', 'ACCEPT',
    ddl_inline_step_sql(2, 3, 'NULL', 'NULL', 'NULL', 'NULL'));
SELECT ddl_case('W', 'step: span_id zero', 'REFUSE perennial_workflow_run_steps_span_ids_nonzero',
    $q$UPDATE perennial_workflow_run_steps SET span_id = 0 WHERE kind = 2$q$);
SELECT ddl_case('W', 'step: wake_up_span_id zero', 'REFUSE perennial_workflow_run_steps_span_ids_nonzero',
    $q$UPDATE perennial_workflow_run_steps SET wake_up_span_id = 0 WHERE kind = 2$q$);
SELECT CASE WHEN inline_attempt_claim_generation IS NULL THEN 'step: inline, started, no attempt in flight'
            ELSE 'step: inline, started, an attempt in flight (its live facts)' END AS row,
       pg_column_size(s.*) AS bytes
FROM perennial_workflow_run_steps s ORDER BY inline_attempt_claim_generation NULLS FIRST;
INSERT INTO perennial_caller_commands VALUES (uuidv7(), now(), NULL, 1, 1, NULL, decode(repeat('ab', 200), 'hex'), NULL),
    (uuidv7(), now(), now(), 1, 2, 1, NULL, NULL);
SELECT CASE state WHEN 1 THEN 'caller command: queued start, 200-byte payload' ELSE 'caller command: applied, no detail'
       END AS row, pg_column_size(c.*) AS bytes FROM perennial_caller_commands c ORDER BY state;
INSERT INTO perennial_child_process_incidents VALUES (1, now(), 1, 9, 2, 1, 100, decode(repeat('ab', 1700), 'hex'));
SELECT 'child incident: one incident, 100 suspects in one group (1,700-byte list)' AS row, pg_column_size(i.*) AS bytes
FROM perennial_child_process_incidents i;
-- the rows that the amendments add or change
TRUNCATE perennial_attempt_queue, perennial_wake_up_queue, perennial_task_run_ends, perennial_task_run_superseded_attempts,
    perennial_operator_commands, perennial_feed_readers CASCADE;
SELECT ddl_case('W', 'w12 begun step attempt with one queue permit (the columns NULL)', 'ACCEPT',
    ddl_stop_entry_sql(1, 3, 'NULL', 'NULL', 4, 'now()', '7', $x$now() + interval '60 seconds'$x$, '1'));
SELECT ddl_case('W', 'w13 stop-requested step attempt with one queue permit', 'ACCEPT',
    ddl_stop_entry_sql(1, 5, '4', 'now()', 4, 'now()', '7', $x$now() + interval '60 seconds'$x$, '1'));
SELECT CASE state WHEN 5 THEN 'queue entry: stop-requested step attempt (stop time and cause), one queue permit'
                  ELSE 'queue entry: begun step attempt, one queue permit (stop columns NULL)' END AS row,
       pg_column_size(e.*) AS bytes FROM perennial_attempt_queue e ORDER BY state;
INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, decode(repeat('cd', 100), 'hex'), NULL);
INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 4, NULL, 1, 1, 1, 19, NULL, 2, 1, 1, 1, repeat('x', 100), NULL, decode(repeat('ef', 50), 'hex'));
SELECT CASE outcome WHEN 1 THEN 'task run end: completed, 100-byte result (error_data NULL)'
                    ELSE 'task run end: failed, 100-byte message, 50-byte error data' END AS row,
       pg_column_size(e.*) AS bytes FROM perennial_task_run_ends e ORDER BY outcome;
INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 4, NULL, 1, 1, 19, NULL, 1, 1, repeat('x', 100), NULL);
SELECT 'superseded attempt: 100-byte message (error_data NULL)' AS row, pg_column_size(a.*) AS bytes
FROM perennial_task_run_superseded_attempts a;
INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), NULL, now(), NULL, NULL, 9, 2, NULL, repeat('r', 40));
SELECT 'operator command: task run cancel, stop requested, 40-byte reason' AS row, pg_column_size(o.*) AS bytes
FROM perennial_operator_commands o;
INSERT INTO perennial_feed_readers VALUES (9, 0, now(), interval '30 days', 'reader-w');
SELECT 'feed reader: with its maximum lag, an 8-byte name' AS row, pg_column_size(r.*) AS bytes FROM perennial_feed_readers r;
-- the rows that add or change
TRUNCATE perennial_task_names, perennial_cluster_settings, perennial_task_runs, perennial_task_run_ends,
    perennial_task_run_superseded_attempts, perennial_workflow_run_wake_ups, perennial_workflow_runs CASCADE;
INSERT INTO perennial_task_names VALUES (601, 1, 7, NULL, 1, 1, 2, NULL, 'bench.task', 1), (602, 1, 7, NULL, NULL, 2, NULL, NULL, 'bench.dbstep', NULL);
SELECT CASE kind WHEN 1 THEN 'task name: a queued task, a 10-byte name (kind, queue, options, registrant)'
                 ELSE 'task name: a database step task, a 12-byte name' END AS row,
       pg_column_size(n.*) AS bytes FROM perennial_task_names n ORDER BY kind;
INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 7, NULL, 30, 30, 30, 30, gen_random_uuid());
SELECT 'cluster settings: the one row (request_record_days, no cluster cap)' AS row, pg_column_size(s.*) AS bytes FROM perennial_cluster_settings s;
INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input, trace_carrier, key_text, schedule_name_id, hook_index, sent_by_workflow_run_id, limit_key_digest, sent_by_step_seq, run_limit_id)
VALUES (uuidv7(), NULL, uuidv7(), NULL, NULL, NULL, NULL, now(), now(), NULL, NULL, 1, 1, 1, NULL, 50, 3, 1, 1, 1, decode(repeat('ab', 200), 'hex'), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
       (uuidv7(), NULL, uuidv7(), uuidv7(), NULL, NULL, NULL, now(), now(), NULL, NULL, 1, 1, 1, NULL, 50, 3, 1, 1, 1, decode(repeat('ab', 200), 'hex'), NULL, convert_to(repeat('k', 20), 'UTF8'), NULL, NULL, NULL, NULL, NULL, NULL);
SELECT CASE WHEN key_text IS NULL THEN 'task run: plain, 200-byte input (key_text NULL)'
            ELSE 'task run: keyed, 200-byte input, 20-byte key text' END AS row,
       pg_column_size(r.*) AS bytes FROM perennial_task_runs r ORDER BY key_text NULLS FIRST;
INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, decode(repeat('cd', 100), 'hex'), NULL);
INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, 6, 11, 1, 1, 1, 8, 1, 2, 2, 1, 1, NULL, NULL, NULL);
SELECT CASE outcome WHEN 1 THEN 'task run end: completed, 100-byte result (exit facts NULL)'
                    ELSE 'task run end: crashed alone (8), killed by signal 11, no message' END AS row,
       pg_column_size(e.*) AS bytes FROM perennial_task_run_ends e ORDER BY outcome;
INSERT INTO perennial_task_run_superseded_attempts VALUES (uuidv7(), now(), now(), now(), now(), 7, 1, 7, 80, 1, 1, 11, 2, 1, 1, repeat('x', 100), NULL);
SELECT 'superseded attempt: lost with its shared child process, the core stopped, 100-byte message' AS row,
       pg_column_size(a.*) AS bytes FROM perennial_task_run_superseded_attempts a;
INSERT INTO perennial_workflow_run_wake_ups VALUES (uuidv7(), 9, now(), now(), 1, 3, NULL, 1, NULL, 3, perennial_mint_span_id()),
    (uuidv7(), 10, now(), now(), 1, 0, 9, 14, 1, 3, perennial_mint_span_id());
SELECT CASE ended_how WHEN 1 THEN 'wake-up record: suspended (exit facts NULL)'
                      ELSE 'wake-up record: stuck (14), killed by signal 9' END AS row,
       pg_column_size(w.*) AS bytes FROM perennial_workflow_run_wake_ups w ORDER BY ended_how;
-- the rows that the hook primitive and the primitives redesign add or
-- change. Each row is stored alone, measured as pg_column_size of the whole row, and printed as one DDLWIDTH line.
CREATE TABLE ddl_widths (n serial, label text, bytes integer);
-- Records the width of the one row of p_table under p_label, then empties p_table. Another count of rows than 1
-- stops the script. The width is read with no aggregate, as the rows above: an aggregate input passes the whole row
-- through a projected tuple, which gives a row under 127 bytes a 1-byte varlena header (3 bytes less).
CREATE FUNCTION ddl_width(p_label text, p_table regclass) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    v_rows bigint;
    v_bytes integer;
BEGIN
    EXECUTE format('SELECT count(*) FROM %s', p_table) INTO v_rows;
    EXECUTE format('SELECT pg_column_size(t.*) FROM %s t', p_table) INTO v_bytes;
    IF v_rows <> 1 THEN
        RAISE EXCEPTION 'ddl_width %: % rows in %, expected 1', p_label, v_rows, p_table;
    END IF;
    INSERT INTO ddl_widths (label, bytes) VALUES (p_label, v_bytes);
    EXECUTE format('TRUNCATE %s CASCADE', p_table);
END $$;
TRUNCATE perennial_workflow_runs, perennial_workflow_run_steps, perennial_task_runs, perennial_workflow_run_signals,
    perennial_cluster_settings, perennial_workflow_run_quarantines CASCADE;
-- Workflow runs: durable, active, an idle wake-up, the model input of 200 bytes
SELECT ddl_case('W', 'w14 durable run, active, idle (the baseline of w15 and w16)', 'ACCEPT',
    ddl_run53_sql(1, p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, idle wake-up, 200-byte input, no end request (baseline)',
                 'perennial_workflow_runs');
SELECT ddl_case('W', 'w15 durable run with an end window', 'ACCEPT',
    ddl_run53_sql(1, p_cancel_seq => '21', p_window_end => $x$now() + interval '1 hour'$x$, p_delivered => '5',
                  p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, idle wake-up, 200-byte input, an end window',
                 'perennial_workflow_runs');
SELECT ddl_case('W', 'w16 durable run, quarantined with its quarantine time', 'ACCEPT',
    ddl_run53_sql(3, p_quarantine => '1', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, quarantined (quarantine_event_seq, quarantined_at), 200-byte input, 1-byte detail',
                 'perennial_workflow_runs');
-- The lookup row of a quarantined run
SELECT ddl_case('W', 'w16q quarantine row of a quarantined run', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_quarantines VALUES (uuidv7(), '2026-01-01 00:00:41+00', 17, 1, 1, 3)$q$);
SELECT ddl_width('quarantine row: the lookup of one quarantined run', 'perennial_workflow_run_quarantines');
-- Steps: durable (segment 1), started, step_seq 50
SELECT ddl_case('W', 'w17 durable queued task step, started, no hook (the baseline of w18 and w19)', 'ACCEPT',
    ddl_step53_sql(1, 3, p_task => true));
SELECT ddl_width('step: durable queued task step, started, no hook (baseline)', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w18 durable queued task step with 1 hook target', 'ACCEPT',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11}'$x$));
SELECT ddl_width('step: durable queued task step, started, 1 hook target', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w19 durable queued task step with 8 hook targets', 'ACCEPT',
    ddl_step53_sql(1, 3, p_task => true, p_hooks => $x$'{11,12,13,14,15,16,17,18}'$x$));
SELECT ddl_width('step: durable queued task step, started, 8 hook targets', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w20 wait for first with 2 work members and 1 signal', 'ACCEPT',
    ddl_step53_sql(13, 3, p_members => $x$'{48,49}'$x$, p_signals => $x$'{7}'$x$));
SELECT ddl_width('step: wait for first, started, 2 work members and 1 signal, an until', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w21 wait for all with 100 members', 'ACCEPT',
    ddl_step53_sql(14, 3, p_members => '(SELECT array_agg(g) FROM generate_series(1, 100) g)', p_remaining => '100'));
SELECT ddl_width('step: wait for all, started, 100 work members (remaining_members 100)', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w22 the bounded start row is removed: no column member_count', 'REFUSE undefined_column:member_count',
    ddl_step53_sql(20, 3, p_member_count => '100', p_open_at_most => '10', p_members_started => '10'));
SELECT ddl_case('W', 'w23 the bounded start member row is removed: no column bounded_start_step_seq', 'REFUSE undefined_column:bounded_start_step_seq',
    ddl_step53_sql(1, 3, p_task => true, p_bounded_by => '40'));
-- Task runs
SELECT ddl_case('W', 'w24 step hook task run (origin 5) with a 40-byte reference input', 'ACCEPT',
    ddl_task_run53_sql(5, p_step => '7', p_hook_index => '1', p_input => $x$decode(repeat('ab', 40), 'hex')$x$));
SELECT ddl_width('task run: step hook (origin 5, step_seq, hook_index), 40-byte reference input', 'perennial_task_runs');
-- Signals
SELECT ddl_case('W', 'w25 signal with its request id and first answer, 100-byte payload', 'ACCEPT',
    ddl_signal53_sql('uuidv7()', '2', $x$decode(repeat('ab', 100), 'hex')$x$));
SELECT ddl_width('signal: dedup digest, request_id, accept_answer, 100-byte payload', 'perennial_workflow_run_signals');
-- Cluster settings: the one row, with no cluster cap and with one
SELECT ddl_case('W', 'w26 cluster settings, no cluster cap', 'ACCEPT',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 7, NULL, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_width('cluster settings: the one row, no cluster cap', 'perennial_cluster_settings');
SELECT ddl_case('W', 'w27 cluster settings with a cluster cap', 'ACCEPT',
    $q$INSERT INTO perennial_cluster_settings VALUES (now(), 1, 1048576, 7, 50, 30, 30, 30, 30, gen_random_uuid())$q$);
SELECT ddl_width('cluster settings: the one row, a cluster cap', 'perennial_cluster_settings');
-- the rows that the durable reach design and the operations design add or
-- change, and the rows of the attack fixes. Each row is stored alone and printed as one
-- DDLWIDTH line; a baseline row stands next to a row that a fact grows.
TRUNCATE perennial_attempt_queue, perennial_wake_up_queue, perennial_task_runs, perennial_task_run_ends,
    perennial_workflow_runs, perennial_workflow_run_steps, perennial_run_limits, perennial_run_limit_keys,
    perennial_run_limit_places, perennial_run_limit_waiters, perennial_hook_targets, perennial_schedule_state,
    perennial_workers, perennial_operator_commands CASCADE;
SELECT ddl_case('W', 'w28 task run: plain, not limited, 200-byte input', 'ACCEPT',
    ddl_task_run53_sql(1, p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('task run: plain, not limited, 200-byte input', 'perennial_task_runs');
SELECT ddl_case('W', 'w29 task run: plain, limited, 200-byte input', 'ACCEPT',
    ddl_task_run53_sql(1, p_limit => '1', p_limit_key => 'uuidv7()', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('task run: plain, limited, 200-byte input', 'perennial_task_runs');
SELECT ddl_case('W', 'w30 task run: sent by a durable function, 200-byte input', 'ACCEPT',
    ddl_task_run53_sql(7, p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('task run: sent by a durable function (origin 7: sender run and step), 200-byte input', 'perennial_task_runs');
SELECT ddl_case('W', 'w31 queue entry: waiting plain attempt', 'ACCEPT',
    ddl_entry54_sql(1, 1));
SELECT ddl_width('attempt entry: waiting plain attempt, not limited', 'perennial_attempt_queue');
SELECT ddl_case('W', 'w32 queue entry: limited waiting attempt', 'ACCEPT',
    ddl_entry54_sql(1, 1, p_limit => '1', p_limit_key => 'uuidv7()'));
SELECT ddl_width('attempt entry: waiting attempt of a limited task run (limit facts)', 'perennial_attempt_queue');
SELECT ddl_case('W', 'w33 queue entry: attempt in state 6', 'ACCEPT',
    ddl_entry54_sql(1, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '7', p_parked => 'now()'));
SELECT ddl_width('attempt entry: attempt waiting for a limit place (state 6: limit facts, arrival number, parked time)', 'perennial_attempt_queue');
SELECT ddl_case('W', 'w34 queue entry: wake-up in state 6 with its run''s next timer', 'ACCEPT',
    ddl_entry54_sql(2, 6, p_limit => '1', p_limit_key => 'uuidv7()', p_wait_seq => '9', p_parked => 'now()',
                    p_deadline => $x$now() + interval '1 day'$x$));
SELECT ddl_width('wake-up entry: waiting for a limit place (state 6, its run''s next timer in deadline)', 'perennial_wake_up_queue');
SELECT ddl_case('W', 'w35 run limit: 8-byte name, a reuse delay', 'ACCEPT',
    $q$INSERT INTO perennial_run_limits VALUES (1, 5, interval '1 second', 1, 'vendor-x', NULL, 1, 1, 1)$q$);
SELECT ddl_width('run limit: the registry row, an 8-byte name, a reuse delay', 'perennial_run_limits');
SELECT ddl_case('W', 'w36 limit key: full, 3 waiters', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_keys VALUES (uuidv7(), NULL, 1, 5, 5, 3)$q$);
SELECT ddl_width('limit key: full (5 places, 5 holders, 3 waiters)', 'perennial_run_limit_keys');
SELECT ddl_case('W', 'w37 limit place: held', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), uuidv7(), now(), NULL, 1, 1, 1)$q$);
SELECT ddl_width('limit place: held (holder, take time)', 'perennial_run_limit_places');
SELECT ddl_case('W', 'w38 limit place: free from a later time', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_places VALUES (uuidv7(), NULL, NULL, now(), 1, 2, NULL)$q$);
SELECT ddl_width('limit place: free from a later time (reuse_from)', 'perennial_run_limit_places');
SELECT ddl_case('W', 'w39 waiter', 'ACCEPT',
    $q$INSERT INTO perennial_run_limit_waiters VALUES (uuidv7(), uuidv7(), 7, 1, 1, 1)$q$);
SELECT ddl_width('waiter: one limited run in the wait line', 'perennial_run_limit_waiters');
-- the registry seed rows again (TRUNCATE... CASCADE of the run limits and the workers took them)
SELECT ddl_seed();
SELECT ddl_case('W', 'w40 hook target: a task with a 1-hour deadline', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (11, 1, NULL, interval '1 hour', 1, 1)$q$);
SELECT ddl_width('hook target: a task with a written deadline', 'perennial_hook_targets');
SELECT ddl_case('W', 'w41 hook target: a workflow', 'ACCEPT',
    $q$INSERT INTO perennial_hook_targets VALUES (13, NULL, 2, NULL, 2, NULL)$q$);
SELECT ddl_width('hook target: a workflow', 'perennial_hook_targets');
SELECT ddl_case('W', 'w42 step: join node, pending', 'ACCEPT',
    ddl_step53_sql(17, 1, p_segment => 'NULL'));
SELECT ddl_width('step: join node, pending, three counters (graph)', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w43 step: send, completed', 'ACCEPT',
    ddl_step53_sql(18, 4, p_task => true));
SELECT ddl_width('step: send (18), completed, its task run', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w44 step: start, completed', 'ACCEPT',
    ddl_step53_sql(19, 4, p_target => 'uuidv7()'));
SELECT ddl_width('step: start (19), completed, its run', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w45 step: wait for first on the end request signal only (the reserved name) and its until', 'ACCEPT',
    ddl_step53_sql(13, 3, p_names_end => 'true'));
SELECT ddl_width('step: wait for first on the end request signal only (the reserved name in signal_name_ids, an until)', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w46 workflow run: a rerun', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '4', p_rerun_of => 'uuidv7()', p_rerun_root => 'uuidv7()', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, a rerun (origin 4: source and chain root), 200-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w47 workflow run: started by a durable function', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '5', p_started_by => 'uuidv7()', p_started_by_step => '9', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, started by a durable function (origin 5: run and step), 200-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w48 workflow run: a step end hook run', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '6', p_depth => '1', p_root => 'uuidv7()', p_hook_of => 'uuidv7()',
                  p_hook_of_step => '4', p_hook_index => '1', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, a step end hook run (origin 6: subject, step, index; depth 1), 200-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w49 workflow run: a trace', 'ACCEPT',
    ddl_run53_sql(1, p_trace => 'uuidv7()', p_carrier => $x$repeat('t', 100)$x$, p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, a trace (16-byte id, 100-byte carrier), 200-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w50 workflow run: limited', 'ACCEPT',
    ddl_run53_sql(1, p_limit => '1', p_limit_key => 'uuidv7()', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, limited, 200-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w51 workflow run: completed with its end position', 'ACCEPT',
    ddl_run53_sql(7, p_ended_at => 'now()', p_outcome => $x$decode(repeat('cd', 100), 'hex')$x$, p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, completed, end position (ended_xact_id), 200-byte input, 100-byte result', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w52 task run end: completed, 100-byte result', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_ends VALUES (uuidv7(), 1, now(), now(), now(), 7, 1, NULL, NULL, 1, 1, 1, 19, NULL, 1, 1, 1, 1, NULL, decode(repeat('cd', 100), 'hex'), NULL)$q$);
SELECT ddl_width('task run end: completed, 100-byte result (task_name_id, origin)', 'perennial_task_run_ends');
SELECT ddl_case('W', 'w53 removed: the fire record row of a fire that made a run (the run holds the fire facts)', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (uuidv7(), NULL, now(), now(), 1, 1, 0, 1, 1, NULL)$q$);
SELECT ddl_case('W', 'w54 removed: the fire record row of a refused fire (perennial_schedule_fire_refusals, part W of )', 'REFUSE undefined_table:perennial_schedule_fires',
    $q$INSERT INTO perennial_schedule_fires VALUES (NULL, NULL, now(), now(), 1, 1, 2, 1, 2, 1)$q$);
SELECT ddl_case('W', 'w56 schedule state: resumed, skipped count', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_state VALUES (1, now(), now(), now(), NULL, uuidv7(), NULL, 3, 1, 1, decode(repeat('ab', 32), 'hex'), now(), false)$q$);
SELECT ddl_width('schedule state: a 7-byte name, its last fire, resumed_at, a skipped count', 'perennial_schedule_state');
-- the worker rows of the next widths stand alone (the seed workers and what references them go)
TRUNCATE perennial_workers CASCADE;
SELECT ddl_case('W', 'w59 worker: live, no drain request', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (501, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, NULL, NULL, 1, 'host-a', 'worker',
    '\x00', 1)$q$);
SELECT ddl_width('worker: live, no drain request', 'perennial_workers');
SELECT ddl_case('W', 'w60 worker: live, a drain request', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (502, 5, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, now(), uuidv7(), 1, 'host-a', 'worker',
    '\x00', 1)$q$);
SELECT ddl_width('worker: live, a drain request (time, command)', 'perennial_workers');
SELECT ddl_case('W', 'w61 operator command: a worker drain request', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), NULL, NULL, now(), 7, NULL, 13, 1, NULL, repeat('r', 40))$q$);
SELECT ddl_width('operator command: a worker drain request (subject_number), a 40-byte reason', 'perennial_operator_commands');
-- the rows that the model amendments and the data needs of API add or change. Each row
-- is stored alone and printed as one DDLWIDTH line; a baseline row stands next to a row that a fact grows
-- (ddl_check_v55_partw.sql, inserted by before the DDLWIDTH lines).
TRUNCATE perennial_attempt_queue, perennial_wake_up_queue, perennial_task_runs, perennial_workflow_runs,
    perennial_workflow_run_steps, perennial_workflow_run_inbox, perennial_workflow_run_signals,
    perennial_workflow_run_signal_replies,
    perennial_run_change_waiters, perennial_run_change_notices, perennial_workflow_run_wait_answers,
    perennial_queue_pauses, perennial_run_limit_growths,
    perennial_schedule_definitions, perennial_schedule_fire_refusals, perennial_task_run_output,
    perennial_workflow_version_waits, perennial_retention_classes, perennial_cluster_settings CASCADE;
SELECT ddl_case('W', 'w62 task run: a schedule fire by the scheduler, 200-byte input', 'ACCEPT',
    ddl_task_run53_sql(2, p_schedule => '5', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('task run: a schedule fire by the scheduler (fired_by, skipped_before), 200-byte input', 'perennial_task_runs');
SELECT ddl_case('W', 'w63 task run: a schedule fire by a fire_slot command, 200-byte input', 'ACCEPT',
    ddl_task_run53_sql(2, p_schedule => '5', p_fired_by => '2', p_skipped => '3', p_fire_command => 'uuidv7()',
                       p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('task run: a schedule fire by a fire_slot command (its command id), 200-byte input', 'perennial_task_runs');
SELECT ddl_case('W', 'w64 workflow run: a schedule fire by the scheduler, 200-byte input', 'ACCEPT',
    ddl_run53_sql(1, p_origin => '2', p_input => $x$decode(repeat('ab', 200), 'hex')$x$));
SELECT ddl_width('workflow run: durable, active, a schedule fire by the scheduler, 200-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w65 queue entry: a limited attempt that arrives when due (state 7)', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), uuidv7(), now(), now(), now(), 1, 1, 1, 50, 7, 1, 0, 1, 0, 1)$q$);
SELECT ddl_width('attempt entry: a limited attempt in state 7 (limit facts, parked_at, arrives_at)', 'perennial_attempt_queue');
SELECT ddl_case('W', 'w66 inbox: another run ended (kind 5)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, uuidv7(), NULL, NULL, 5, NULL, NULL, 1, NULL)$q$);
SELECT ddl_width('inbox item: another run ended (kind 5, other_run_id)', 'perennial_workflow_run_inbox');
SELECT ddl_case('W', 'w67 inbox: a reply arrived (kind 6)', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_inbox VALUES (uuidv7(), 1, uuidv7(), 7, NULL, 6, NULL, NULL, NULL, NULL)$q$);
SELECT ddl_width('inbox item: a reply arrived (kind 6, other_run_id, signal_seq)', 'perennial_workflow_run_inbox');
SELECT ddl_case('W', 'w68 step: a wait for first with one work member', 'ACCEPT',
    ddl_step53_sql(13, 3, p_members => $x$'{3}'$x$, p_due => 'now()'));
SELECT ddl_width('step: a wait for first with one work member and an until', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w69 step: a wait for first with one work member and two change members of fact 1', 'ACCEPT',
    regexp_replace(ddl_step53_sql(13, 3, p_members => $x$'{3}'$x$, p_due => 'now()'), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, change_target_ids, change_fact_kinds, change_value_name_ids)\1, ARRAY[uuidv7(), uuidv7()], ARRAY[1, 1]::smallint[], ARRAY[0, 0])'));
SELECT ddl_width('step: a wait for first with one work member, an until and two change members (three lists)', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w70 step: a wait for first with two keyed signal members', 'ACCEPT',
    regexp_replace(ddl_step53_sql(13, 3, p_signals => $x$'{7,8}'$x$), 'hook_target_ids\)(.*)\)$',
                   'hook_target_ids, signal_match_key_digests)\1, ARRAY[uuidv7(), uuidv7()])'));
SELECT ddl_width('step: a wait for first with two signal members, each with a match key', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w71 signal: 100-byte payload, no sender, no match key', 'ACCEPT',
    ddl_signal53_sql('uuidv7()', '2', $x$decode(repeat('ab', 100), 'hex')$x$));
SELECT ddl_width('signal: 100-byte payload, no sender, no match key', 'perennial_workflow_run_signals');
SELECT ddl_case('W', 'w72 signal: sent by a durable function, a 20-byte match key, 100-byte payload', 'ACCEPT',
    regexp_replace(replace(ddl_signal53_sql('uuidv7()', '2', $x$decode(repeat('ab', 100), 'hex')$x$),
                           'accept_answer, buffered_count, payload)',
                           'accept_answer, buffered_count, payload, sent_by_workflow_run_id, sent_by_step_seq, match_key_digest, match_key_text)'),
                   '\)$', ', uuidv7(), 3, uuidv7(), convert_to(repeat(''k'', 20), ''UTF8''))'));
SELECT ddl_width('signal: a sender run and step, a 20-byte match key and its digest, 100-byte payload', 'perennial_workflow_run_signals');
SELECT ddl_case('W', 'w73 signal reply', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_signal_replies VALUES (uuidv7(), uuidv7(), 4, now(), 9, 3)$q$);
SELECT ddl_width('signal reply: the replying run, the signal identity, its seq, the reply step', 'perennial_workflow_run_signal_replies');
SELECT ddl_case('W', 'w74 change waiter of fact 1', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_waiters VALUES (uuidv7(), uuidv7(), 4, 0, NULL, NULL, 3, 2, 1)$q$);
SELECT ddl_width('change waiter: the target, the waiting run, its wait step, fact 1', 'perennial_run_change_waiters');
SELECT ddl_case('W', 'w75 change notice of fact 1', 'ACCEPT',
    $q$INSERT INTO perennial_run_change_notices VALUES (uuidv7(), now(), 0, 2, 1)$q$);
SELECT ddl_width('change notice: one changed target and fact that owes its waiters an inbox item', 'perennial_run_change_notices');
SELECT ddl_case('W', 'w75a wait answer: one answered member of an open wait for all, a 100-byte answer', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_run_wait_answers VALUES (uuidv7(), now(), 4, 0, decode(repeat('ab', 100), 'hex'))$q$);
SELECT ddl_width('wait answer: one answered member of an open wait for all, a 100-byte answer', 'perennial_workflow_run_wait_answers');
-- the registry seed rows and run limit 1 again (the registry foreign keys of w76 to w82)
SELECT ddl_seed();
INSERT INTO perennial_run_limits VALUES (1, 5, NULL, 1, 'ddl.seed.limit', NULL, 1, 1) ON CONFLICT DO NOTHING;
SELECT ddl_case('W', 'w76 queue pause', 'ACCEPT', $q$INSERT INTO perennial_queue_pauses VALUES (uuidv7(), now(), 1)$q$);
SELECT ddl_width('queue pause: one paused queue #2', 'perennial_queue_pauses');
SELECT ddl_case('W', 'w77 run limit growth', 'ACCEPT', $q$INSERT INTO perennial_run_limit_growths VALUES (1, uuidv7(), uuidv7())$q$);
SELECT ddl_width('run limit growth: the grow pass of one limit, its cursor', 'perennial_run_limit_growths');
SELECT ddl_case('W', 'w78 schedule definition: code, a task target, a 9-byte pattern, a 3-byte zone, a 20-byte input', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (1, NULL, uuidv7(), now(), interval '1 hour', 1, NULL, NULL, 1, 50, 1, 1, 1, decode(repeat('ab', 20), 'hex'), '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_width('schedule definition: code, a task target with priority and a deadline after the fire time, 20-byte input', 'perennial_schedule_definitions');
SELECT ddl_case('W', 'w79 refused fire', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_fire_refusals VALUES (now(), now(), 1, 2, 1)$q$);
SELECT ddl_width('refused fire: the event of a fire that made no run', 'perennial_schedule_fire_refusals');
SELECT ddl_case('W', 'w80 output chunk of 1 KiB (bytes_through bigint)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 1024, 1, 1, 1, 1, decode(repeat('ab', 1024), 'hex'))$q$);
SELECT ddl_width('output chunk: 1 KiB of data (bytes_through bigint)', 'perennial_task_run_output');
SELECT ddl_case('W', 'w81 output end marker (bytes_through bigint)', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_output VALUES (uuidv7(), now(), 5368709120, 100000, 1, 1, 2, NULL)$q$);
SELECT ddl_width('output end marker: no data, 64-bit bytes_through', 'perennial_task_run_output');
SELECT ddl_case('W', 'w82 wait edge', 'ACCEPT', $q$INSERT INTO perennial_workflow_version_waits VALUES (1, 1, 1, 1, NULL)$q$);
SELECT ddl_width('wait edge: kind 1 to a task name, lowest_target_version NULL', 'perennial_workflow_version_waits');
SELECT ddl_case('W', 'w82b wait edge: kind 1 to a workflow with its lowest target version', 'ACCEPT',
    $q$INSERT INTO perennial_workflow_version_waits VALUES (1, 1, 1, 2, 1)$q$);
SELECT ddl_width('wait edge: kind 1 to a workflow with lowest_target_version (the widest edge)', 'perennial_workflow_version_waits');
-- the class row stands alone
TRUNCATE perennial_retention_classes CASCADE;
SELECT ddl_case('W', 'w83 retention class: 3,650 days, 229-day leaves (the rule; 2-day leaves)', 'ACCEPT',
    $q$INSERT INTO perennial_retention_classes VALUES (50, 2, 1, 3650, 229)$q$);
SELECT ddl_width('retention class: 3,650 days with 229-day leaves (leaf_days; rule)', 'perennial_retention_classes');
-- the rows that the data amendments and the fixes baseline-* add or change. Each row is stored alone and
-- printed as one DDLWIDTH line; a baseline row stands next to a row that a fact grows (ddl_check_v56_partw.sql,
-- inserted by before the DDLWIDTH lines).
TRUNCATE perennial_attempt_queue, perennial_wake_up_queue, perennial_task_runs, perennial_workflow_runs,
    perennial_workflow_run_steps, perennial_workflow_run_inbox, perennial_workflow_run_signals, perennial_run_change_waiters,
    perennial_run_change_notices, perennial_idempotency_keys, perennial_operator_commands,
    perennial_schedule_definitions CASCADE;
SELECT ddl_case('W', 'w84 workflow run: durable, active, 1-byte input', 'ACCEPT',
    k_run(1));
SELECT ddl_width('workflow run: durable, active, no end request columns, 1-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w85 workflow run: a pending version move', 'ACCEPT', k_run(1, p_pending => '3'));
SELECT ddl_width('workflow run: durable, active, a pending version move (pending_version_id), 1-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w86 workflow run: an end window (both forms)', 'ACCEPT', k_run(1, p_window => $x$now() + interval '1 hour'$x$));
SELECT ddl_width('workflow run: durable, active, an end window (end_window_ends_at), 1-byte input', 'perennial_workflow_runs');
SELECT ddl_case('W', 'w87 task run: a deadline before the first attempt', 'ACCEPT',
    k_task_run('deadline, deadline_scope', $x$now() + interval '1 hour', 1$x$));
SELECT ddl_width('task run: plain, a deadline with its scope (deadline_scope), 1-byte input', 'perennial_task_runs');
SELECT ddl_case('W', 'w88 task run: keyed, a 20-byte key text plus a 29-byte codec frame (49 stored bytes)', 'ACCEPT',
    k_task_run('key_digest, key_text', $x$uuidv7(), decode(repeat('ab', 49), 'hex')$x$));
SELECT ddl_width('task run: plain, keyed, 49 stored bytes of key text (bytea), 1-byte input', 'perennial_task_runs');
SELECT ddl_case('W', 'w89 step: a wait for first with one member of each fact (end, state, a published value)', 'ACCEPT',
    k_step(13, 3, 'change_target_ids, change_fact_kinds, change_value_name_ids, due_at',
           $x$ARRAY[uuidv7(), uuidv7(), uuidv7()], '{1,2,3}', '{0,0,5}', now()$x$));
SELECT ddl_width('step: a wait for first with three other-run members and an until (change_target_ids, change_fact_kinds, change_value_name_ids)', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w90 step: a recorded command (kind 24, completed)', 'ACCEPT', k_step(7, 4, 'target_workflow_run_id', 'uuidv7()'));
SELECT ddl_width('step: a recorded command, completed, its target run (kind 24)', 'perennial_workflow_run_steps');
SELECT ddl_case('W', 'w91 change waiter: fact 1 (end)', 'ACCEPT', k_waiter(1, 1, 0, 'NULL', 'NULL'));
SELECT ddl_width('change waiter: fact 1 (end) of a task run', 'perennial_run_change_waiters');
SELECT ddl_case('W', 'w92 change waiter: fact 3 (a published value) with its token', 'ACCEPT', k_waiter(2, 3, 5, 'NULL', '12'));
SELECT ddl_width('change waiter: fact 3 (one published value) with its token', 'perennial_run_change_waiters');
SELECT ddl_case('W', 'w93 change notice: fact 2 (state)', 'ACCEPT', k_notice(2, 2, 0));
SELECT ddl_width('change notice: fact 2 (state) of a workflow run', 'perennial_run_change_notices');
SELECT ddl_case('W', 'w94 inbox: another run changed (kind 5, fact 2)', 'ACCEPT', k_inbox('uuidv7()', 'NULL', 5, 'NULL', '2'));
SELECT ddl_width('inbox item: another run changed (kind 5, other_run_id, fact_kind)', 'perennial_workflow_run_inbox');
SELECT ddl_case('W', 'w95 idempotency key: ended, one window (keep), its end kind', 'ACCEPT',
    k_key('now()', $x$interval '7 days'$x$, $x$interval '7 days'$x$, 2, '1'));
SELECT ddl_width('idempotency key: ended, one window keep, end_kind', 'perennial_idempotency_keys');
SELECT ddl_case('W', 'w97 operator command: a recorded cancel (issuer run and step), a 40-byte reason', 'ACCEPT',
    $q$INSERT INTO perennial_operator_commands VALUES (uuidv7(), uuidv7(), uuidv7(), now(), NULL, 7, 5, 1, NULL, repeat('r', 40))$q$);
SELECT ddl_width('operator command: a recorded cancel by a run (issued_by_run_id, issued_by_step_seq), a 40-byte reason', 'perennial_operator_commands');
SELECT ddl_case('W', 'w98 signal: the end request (reserved name, a 120-byte EndRequest payload)', 'ACCEPT',
    ddl_signal53_sql('uuidv7()', '2', $x$decode(repeat('ab', 120), 'hex')$x$));
SELECT ddl_width('signal: an end request, payload_digest, a 120-byte payload', 'perennial_workflow_run_signals');
-- the registry seed rows again (the class rows went before w83)
SELECT ddl_seed();
SELECT ddl_case('W', 'w99 schedule definition: code, a task target, a 20-byte input, its request digest', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_definitions VALUES (1, NULL, uuidv7(), now(), interval '1 hour', 1, NULL, NULL, 1, 50, 1, 1, 1, decode(repeat('ab', 20), 'hex'), '0 * * * *', 'UTC', 'set')$q$);
SELECT ddl_width('schedule definition: code, a task target, 20-byte input, request_digest', 'perennial_schedule_definitions');
-- the rows that adds or changes (the typed worker snapshot, the schedule state with its pause, the
-- sweep marks, the versions that a worker serves, the value names of a task; a task run published value; item
-- 5: a feed group of 1 and of 10 events, a sequenced group;: the attempt entry and the wake-up entry in their
-- own tables). Each row is stored alone and printed as one DDLWIDTH line (ddl_check_v57_partw.sql, inserted by
-- before the DDLWIDTH lines).
TRUNCATE perennial_attempt_queue, perennial_wake_up_queue, perennial_feed_pending, perennial_feed_events, perennial_feed_counter,
    perennial_worker_states, perennial_schedule_state, perennial_sweep_marks, perennial_task_run_published_values CASCADE;
SELECT ddl_case('W', 'w101 attempt entry: waiting plain attempt', 'ACCEPT',
    $q$INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id) VALUES (uuidv7(), now(), 1, 1, 50, 1, 1, 0, 1, 0, 1)$q$);
SELECT ddl_width('attempt entry: waiting plain attempt', 'perennial_attempt_queue');
SELECT ddl_case('W', 'w102 wake-up entry: waiting', 'ACCEPT',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, route_id, priority, state, retention_class_id) VALUES (uuidv7(), now(), 3, 50, 1, 3)$q$);
SELECT ddl_width('wake-up entry: waiting', 'perennial_wake_up_queue');
SELECT ddl_case('W', 'w103 wake-up entry: claimed, one queue permit', 'ACCEPT',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, claim_generation, route_id, worker_id, priority, state, retention_class_id, queue_stripe) VALUES (uuidv7(), now(), now(), 7, 3, 7, 50, 2, 3, 1)$q$);
SELECT ddl_width('wake-up entry: claimed, its claim time and generation, one queue permit', 'perennial_wake_up_queue');
SELECT ddl_case('W', 'w104 wake-up entry: a limited run that arrives when due (state 7)', 'ACCEPT',
    $q$INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id, run_limit_id, priority, state, retention_class_id) VALUES (uuidv7(), uuidv7(), now(), now(), now(), 3, 1, 50, 7, 3)$q$);
SELECT ddl_width('wake-up entry: a limited run in state 7 (limit facts, parked_at, arrives_at)', 'perennial_wake_up_queue');
SELECT ddl_case('W', 'w105 task run published value: a 100-byte value', 'ACCEPT',
    $q$INSERT INTO perennial_task_run_published_values VALUES (uuidv7(), now(), 7, 9001, 3, 1, 1, decode(repeat('ab', 100), 'hex'))$q$);
SELECT ddl_width('task run published value: a 100-byte value, its publish count', 'perennial_task_run_published_values');
SELECT ddl_case('W', 'w106 feed group: one event (a task run sent, packed bytea = B)', 'ACCEPT',
    $q$INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) VALUES (pg_current_xact_id()::text::bigint, 1, 1, perennial_feed_event(1::smallint, uuidv7(), NULL, 1::smallint, 1::smallint, 1::bigint, now(), NULL, NULL))$q$);
SELECT ddl_width('feed group: one event, a task run sent (packed bytea; = B)', 'perennial_feed_pending');
SELECT ddl_case('W', 'w107 feed group: ten events (task runs ended in one end batch, packed bytea)', 'ACCEPT',
    $q$INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) VALUES (pg_current_xact_id()::text::bigint, 2, 10, (SELECT string_agg(perennial_feed_event(2::smallint, uuidv7(), NULL, 1::smallint, 1::smallint, 0::bigint, now(), NULL, NULL), ''::bytea) FROM generate_series(1, 10)))$q$);
SELECT ddl_width('feed group: ten events, task runs ended (packed bytea; = B)', 'perennial_feed_pending');
SELECT ddl_case('W', 'w108 feed counter: the one row', 'ACCEPT', $q$INSERT INTO perennial_feed_counter VALUES (1, 1, 0, '{}', '-infinity')$q$);
SELECT ddl_case('W', 'w109 feed group: one event, sequenced (packed bytea)', 'ACCEPT',
    $q$INSERT INTO perennial_feed_events (position, xact_id, sequenced_at, event_count, events) VALUES (1, 100, now(), 1, perennial_feed_event(1::smallint, uuidv7(), NULL, 1::smallint, 1::smallint, 1::bigint, now(), NULL, NULL))$q$);
SELECT ddl_width('feed event group: one event, sequenced (position, sequenced_at, packed bytea; = B)', 'perennial_feed_events');
SELECT ddl_case('W', 'w110 worker snapshot: typed, two child processes, one task name without a body', 'ACCEPT',
    $q$INSERT INTO perennial_worker_states (worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, seats_isolated, seats_shared_async, seats_shared_thread, seats_down, child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, child_pids, child_modes, child_states, child_occupants, child_stuck, child_drain_started_at, child_drain_deadline, tasks_without_body, hostname, profile_name, app_databases_without_listen, app_databases_without_listen_since) VALUES (9001, now(), now(), 104857600, 209715200, 4001, 250, 3, 1, 2, 4, 2, 0, 0, 2, 1, 3, 1, '{1,2}', '{5001,5002}', '{2,3}', '{1,1}', '{12,3}', '{0,0}', '{}', '{}', '{7}', 'host-a', 'default', '{}', '{}')$q$);
SELECT ddl_width('worker snapshot: typed columns, two child processes, two queues, one task name without a body', 'perennial_worker_states');
SELECT ddl_case('W', 'w111 schedule state: paused (its time and command)', 'ACCEPT',
    $q$INSERT INTO perennial_schedule_state VALUES (9001, now(), now(), now(), now(), uuidv7(), uuidv7(), 3, 1, 2, decode(repeat('ab', 32), 'hex'), now(), false)$q$);
SELECT ddl_width('schedule state: by schedule_name_id, paused (paused_at, pause_command_id, firing_state)', 'perennial_schedule_state');
SELECT ddl_case('W', 'w112 sweep mark: one record kind', 'ACCEPT', $q$INSERT INTO perennial_sweep_marks VALUES (now(), 1)$q$);
SELECT ddl_width('sweep mark: one row per record kind', 'perennial_sweep_marks');
SELECT ddl_case('W', 'w113 worker 9002 for the version row', 'ACCEPT',
    $q$INSERT INTO perennial_workers VALUES (9002, 0, interval '185 seconds', interval '35 seconds', interval '60 seconds', now(), now(), NULL, NULL, NULL, NULL, 1, 'h', 'p', '\x00', 1)$q$);
SELECT ddl_case('W', 'w114 worker version: version 1 served by worker 9002', 'ACCEPT',
    $q$INSERT INTO perennial_worker_workflow_versions VALUES (1, 9002)$q$);
SELECT ddl_width('worker version: one version that a live worker serves', 'perennial_worker_workflow_versions');
TRUNCATE perennial_idempotency_keys;
SELECT ddl_case('W', 'w115 idempotency key: Once.forever ended (keep NULL, expires_at infinity)', 'ACCEPT',
    $q$INSERT INTO perennial_idempotency_keys VALUES (uuidv7(), uuidv7(), uuidv7(), 'infinity'::timestamptz, NULL, 1, 2, 1)$q$);
SELECT ddl_width('idempotency key: Once.forever ended (keep NULL, expires_at infinity)', 'perennial_idempotency_keys');
SELECT 'DDLWIDTH ' || label || ': ' || bytes || ' bytes' AS ddlwidth FROM ddl_widths ORDER BY n;
SELECT 'DDLWIDTH cases_ok=' || count(*) FILTER (WHERE pass) || '/' || count(*) FROM ddl_results WHERE part = 'W';
