-- test suite: each row rule function of 0002_row_rules.sql refuses exactly the rows that the readable CHECKs of its
-- table refuse, and names the same constraint. Run in a database with two schemas: rd (the schema) and rr (the
-- schema, then the row rules).
--
-- The verdict of a row for a table is 'PASS', or the name of the first CHECK, in the byte order of the names, whose
-- expression is false. PostgreSQL tests the CHECKs of a table in that order, so it is the constraint that a write of
-- the row names. The readable verdict comes from the stored CHECKs of the readable schema (pg_get_expr); the verdict
-- of a function comes from a call of it: 'PASS' when it returns true, else the constraint name of the
-- check_violation that it raises. A row for which a rule raises another error has the verdict 'ERROR <SQLSTATE>'.
-- 1. RULETABLES, RULENAMES: the tables that have a row rule function; per table the CHECK names of the readable
-- table, the constraint names that the function can raise, and the CHECKs that the table still has.
-- 2. RULECALL: the one CHECK of the table calls the function with the columns that are its arguments, in the order
-- of the arguments, and each argument has the type of its column.
-- 3. RULETEXT: each rule text of the function, stored as a CHECK of a copy of the table, is the same stored
-- expression as the readable CHECK of its name; the rules are in the byte order of the names; the test of all rules
-- of the function is the AND of these rule texts, each one IS NOT FALSE.
-- 4. RULEROWS: per rule, rows over the value classes (rrp.classes) of the columns that the rule reads, on each base
-- of its table. A base gives the values of every other column: the base 'nulls' (NULL in every column), and the
-- written bases (rrp.base_rows: rows that pass every rule of their table). On 'nulls': every combination when
-- there are at most 40,000, else 10,000 random combinations; on a written base: at most 5,000, else 2,000. Each
-- line gives the rows, the rows that pass, the rows that this rule refuses first, and the rows whose two verdicts
-- differ.
-- 5. RULESAMPLE: per table, rows over the value classes of every column that a rule reads: every combination when
-- there are at most 10,000, else 10,000 random combinations.
-- 6. RULENULLS, RULEBASE, RULEWITNESS: real writes. Each table has two copies with its columns and its CHECKs and
-- nothing else: one with the readable CHECKs, one with the CHECK that calls the function. A copy holds one row with
-- NULL in every column, put there before its CHECKs; a write sets columns of that row. RULENULLS writes the row of
-- NULLs again: both copies give it the same verdict. RULEBASE writes each written base: both copies take it.
-- RULEWITNESS writes, for each rule, a row that this rule refuses first: the smallest such row of 4, and a written
-- row where 4 has none (a value over a length bound of 255 MiB). Both copies refuse it with SQLSTATE 23514 and the
-- name of the rule.
-- 7. RULEREFUSED: the rules with a refused write of 6, and the rules without one.
-- 8. RULESHORT: a row that passes a short test of a function breaks no rule of its table, so the function may pass it
-- without the test of all rules. Each test inside a short test is one of four forms, else it is counted as unknown: a
-- rule of the table as it is written (a kept rule), `column = number`, `column IS NOT NULL`, and one num_nonnulls of
-- columns that is 0. The last three fix columns. A column that no such test names is open: it may have any value or none.
-- A kept rule holds, because the short test asks it. Every other rule is left out of the short test, and it is tested on
-- every combination of the values that the short test lets pass: the number, NULL, every value class that is not NULL,
-- and for an open column every value class and NULL. A left-out rule is unproven when no row tested it, and broken rows
-- are the rows for which it is false.
\set ON_ERROR_STOP on
CREATE SCHEMA rrp;
SET search_path = rrp;

-- the CHECKs of the tables of a schema that are not partitions: the stored expression of each (pg_get_expr) and the
-- columns that it reads
CREATE FUNCTION rrp.checks(p_schema text) RETURNS TABLE (tbl text, conname text, expr text, conkey smallint[])
    LANGUAGE sql STABLE AS $$
    SELECT c.relname::text, k.conname::text, pg_get_expr(k.conbin, k.conrelid), k.conkey
    FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = p_schema AND k.contype = 'c' AND c.relkind IN ('r', 'p') AND NOT c.relispartition $$;

-- The value classes of a column of the type p_type for the rule text p_expr, as text literals (NULL element: SQL
-- NULL). NULL, and by type: an integer column every integer constant of the text, one below and one above it, and 0;
-- a time column three times an hour apart; a uuid column two ids; an interval column bounds around 0, 1 day, 30 and
-- 365 days; an array column NULL, empty, one and three elements, a NULL element and two dimensions; a text or bytea
-- column short, empty and long values. A time, uuid or text column also takes each constant of its type in the rule
-- text ('infinity'::timestamp with time zone). A text or bytea column also takes, for each length bound of the rule
-- text up to 131,072 bytes (octet_length(c) <= n), a value of n bytes and one of n + 1 bytes.
CREATE FUNCTION rrp.classes(p_type text, p_expr text) RETURNS text[] LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_ints bigint[];
    v_lo bigint;
    v_hi bigint;
    v_constants text[] := ARRAY(SELECT DISTINCT m[1]
                                FROM regexp_matches(p_expr, '''([^'']*)''::' || replace(p_type, '[]', '\[\]') || '(?![a-z \[])', 'g') AS m
                                ORDER BY 1);
    v_lengths integer[] := ARRAY(SELECT DISTINCT (m[1])::integer + d
                                 FROM regexp_matches(p_expr, 'octet_length\([a-z_]+\) <= ([0-9]{1,6})(?![0-9])', 'g') AS m,
                                      (VALUES (0), (1)) dd(d)
                                 WHERE (m[1])::integer <= 131072 ORDER BY 1);
BEGIN
    IF p_type IN ('smallint', 'integer', 'bigint') THEN
        v_lo := CASE p_type WHEN 'smallint' THEN -32768 WHEN 'integer' THEN -2147483648 ELSE -9223372036854775807 END;
        v_hi := CASE p_type WHEN 'smallint' THEN 32767 WHEN 'integer' THEN 2147483647 ELSE 9223372036854775807 END;
        SELECT array_agg(DISTINCT x ORDER BY x) INTO v_ints FROM (
            SELECT (m[1])::bigint + d AS x
            FROM regexp_matches(p_expr, '(?:^|[^0-9a-z_.])([0-9]{1,18})(?![0-9])', 'g') AS m, (VALUES (-1), (0), (1)) dd(d)
            UNION SELECT 0) s;
        RETURN ARRAY[NULL::text] || ARRAY(SELECT x::text FROM unnest(v_ints) x WHERE x BETWEEN v_lo AND v_hi);
    ELSIF p_type = 'timestamp with time zone' THEN
        RETURN ARRAY[NULL, '2026-12-07 11:00:00+00', '2026-12-07 12:00:00+00', '2026-12-07 13:00:00+00'] || v_constants;
    ELSIF p_type = 'uuid' THEN
        RETURN ARRAY[NULL, '019af000-0000-7000-8000-000000000001', '019af000-0000-7000-8000-000000000002'] || v_constants;
    ELSIF p_type = 'interval' THEN
        RETURN ARRAY[NULL, '-00:00:01', '00:00:00', '00:00:01', '1 day', '1 day 00:00:01', '30 days',
                     '30 days 00:00:01', '365 days', '366 days'];
    ELSIF p_type = 'boolean' THEN
        RETURN ARRAY[NULL, 'true', 'false'];
    ELSIF p_type = 'text' OR p_type LIKE 'character%' THEN
        RETURN ARRAY[NULL, '', 'a', 'ab_c.d-1', repeat('x', 300)] || v_constants
               || ARRAY(SELECT repeat('x', n) FROM unnest(v_lengths) n);
    ELSIF p_type = 'bytea' THEN
        RETURN ARRAY[NULL, '\x', '\x00', '\x' || repeat('ab', 300)]
               || ARRAY(SELECT '\x' || repeat('61', n) FROM unnest(v_lengths) n);
    ELSIF p_type IN ('smallint[]', 'integer[]', 'bigint[]') THEN
        RETURN ARRAY[NULL, '{}', '{1}', '{1,2,3}', '{0}', '{4,11}', '{1,NULL}', '{{1},{2}}', '[0:0]={1}'];
    ELSIF p_type = 'uuid[]' THEN
        RETURN ARRAY[NULL, '{}', '{019af000-0000-7000-8000-000000000001}',
                     '{019af000-0000-7000-8000-000000000001,019af000-0000-7000-8000-000000000002,NULL}'];
    ELSIF p_type = 'timestamp with time zone[]' THEN
        RETURN ARRAY[NULL, '{}', '{"2026-12-07 12:00:00+00"}', '{"2026-12-07 12:00:00+00",NULL}'];
    ELSIF p_type IN ('bytea[]', 'text[]') THEN
        RETURN ARRAY[NULL, '{}', '{a}', '{a,NULL}', '{' || repeat('x', 1100) || '}'];
    END IF;
    RAISE EXCEPTION 'rrp.classes: no classes for type %', p_type;
END $$;

-- the tables with a row rule function: the arguments of the function (the columns that a rule reads) with their
-- types, its source with that of the function that refuses a row, and the stored text of the CHECK of the table that calls it
CREATE TABLE rrp.tables AS
SELECT c.relname::text AS tbl, p.proargnames::text[] AS args,
       ARRAY(SELECT format_type(u.t, NULL) FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY AS u(t, o) ORDER BY u.o) AS types,
       p.prosrc || refusing.prosrc AS source, pg_get_expr(k.conbin, k.conrelid) AS call
FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_proc p ON p.pronamespace = n.oid AND p.proname = c.relname || '_row_rules'
JOIN pg_proc refusing ON refusing.pronamespace = n.oid AND refusing.proname = c.relname || '_refuse_row'
WHERE n.nspname = 'rr' AND k.contype = 'c' AND k.conname = c.relname || '_row_rules' AND NOT c.relispartition;

-- the rules: the stored CHECKs of the readable tables that have a row rule function
CREATE TABLE rrp.rules AS
SELECT r.tbl, r.conname, r.expr, r.conkey FROM rrp.checks('rd') r JOIN rrp.tables t USING (tbl);

-- the constraint names that each function can raise
CREATE TABLE rrp.raised AS
SELECT t.tbl, m[1] AS conname
FROM rrp.tables t CROSS JOIN LATERAL regexp_matches(t.source, 'CONSTRAINT = ''([a-z0-9_]+)''', 'g') m;

-- the rules inside each function, in the order of the function: the text of each rule and the constraint name of
-- its refusal
CREATE TABLE rrp.function_rules AS
SELECT t.tbl, m.pos, m.found[2] AS conname, m.found[1] AS rule_text
FROM rrp.tables t
CROSS JOIN LATERAL regexp_matches(
    t.source,
    'IF NOT \((.*?)\) THEN\n\s+RAISE EXCEPTION USING ERRCODE = ''check_violation''[^\n]*\n\s+CONSTRAINT = ''([a-z0-9_]+)''',
    'g') WITH ORDINALITY AS m(found, pos);

-- 1. RULETABLES, RULENAMES
SELECT 'RULETABLES tables=' || (SELECT count(*) FROM rrp.tables)
       || ' functions=' || (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                            WHERE n.nspname = 'rr' AND p.proname LIKE '%\_row\_rules')
       || ' rules=' || (SELECT count(*) FROM rrp.rules)
       || ' checks_of_the_readable_schema=' || (SELECT count(*) FROM rrp.checks('rd'));

SELECT 'RULENAMES ' || t.tbl
       || ' readable=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl)
       || ' in_function=' || (SELECT count(*) FROM rrp.raised f WHERE f.tbl = t.tbl)
       || ' missing_in_function=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl
              AND NOT EXISTS (SELECT 1 FROM rrp.raised f WHERE f.tbl = r.tbl AND f.conname = r.conname))
       || ' unknown_in_function=' || (SELECT count(*) FROM rrp.raised f WHERE f.tbl = t.tbl
              AND NOT EXISTS (SELECT 1 FROM rrp.rules r WHERE r.tbl = f.tbl AND r.conname = f.conname))
       || ' checks_of_the_table=' || (SELECT count(*) FROM rrp.checks('rr') k WHERE k.tbl = t.tbl)
FROM rrp.tables t ORDER BY t.tbl;

-- 2. RULECALL (the function is in the schema rr, which is not in the search path: its name prints with rr.)
SELECT 'RULECALL ' || t.tbl || ' arguments=' || cardinality(t.args)
       || ' call_in_argument_order='
       || (t.call = 'rr.' || t.tbl || '_row_rules('
                    || (SELECT string_agg(format('%I', a.name), ', ' ORDER BY a.n)
                        FROM unnest(t.args) WITH ORDINALITY AS a(name, n)) || ')')
       || ' argument_types_differ='
       || (SELECT count(*) FROM unnest(t.args, t.types) AS a(name, typ)
           WHERE NOT EXISTS (SELECT 1 FROM pg_attribute c
                             WHERE c.attrelid = ('rr.' || t.tbl)::regclass AND c.attname = a.name
                               AND format_type(c.atttypid, c.atttypmod) = a.typ))
FROM rrp.tables t ORDER BY t.tbl;

-- The copies of each table, with its columns and no NOT NULL: copy_text_ (each rule text of the function as a
-- CHECK), copy_readable_ (the readable CHECKs) and copy_row_rules_ (the CHECK that calls the function). The last two
-- hold one row of NULLs. That row is there before the CHECKs (NOT VALID: a rule can refuse a row of NULLs), and each
-- later write of it is tested by them.
DO $$
DECLARE
    v record;
BEGIN
    FOR v IN SELECT tbl FROM rrp.tables LOOP
        EXECUTE format('CREATE TABLE rrp.%I (LIKE rd.%I)', 'copy_text_' || v.tbl, v.tbl);
        EXECUTE format('CREATE TABLE rrp.%I (LIKE rd.%I)', 'copy_readable_' || v.tbl, v.tbl);
        EXECUTE format('CREATE TABLE rrp.%I (LIKE rr.%I)', 'copy_row_rules_' || v.tbl, v.tbl);
    END LOOP;
    FOR v IN SELECT c.relname, a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
             WHERE c.relnamespace = 'rrp'::regnamespace AND c.relname ~ '^copy_(readable|row_rules)_'
               AND a.attnum > 0 AND a.attnotnull AND NOT a.attisdropped LOOP
        EXECUTE format('ALTER TABLE rrp.%I ALTER COLUMN %I DROP NOT NULL', v.relname, v.attname);
    END LOOP;
    FOR v IN SELECT tbl, call FROM rrp.tables LOOP
        EXECUTE format('INSERT INTO rrp.%I DEFAULT VALUES', 'copy_readable_' || v.tbl);
        EXECUTE format('INSERT INTO rrp.%I DEFAULT VALUES', 'copy_row_rules_' || v.tbl);
        EXECUTE format('ALTER TABLE rrp.%I ADD CONSTRAINT %I CHECK (%s) NOT VALID',
                       'copy_row_rules_' || v.tbl, v.tbl || '_row_rules', v.call);
    END LOOP;
    FOR v IN SELECT tbl, conname, expr FROM rrp.rules LOOP
        EXECUTE format('ALTER TABLE rrp.%I ADD CONSTRAINT %I CHECK (%s) NOT VALID',
                       'copy_readable_' || v.tbl, v.conname, v.expr);
    END LOOP;
    FOR v IN SELECT tbl, conname, rule_text FROM rrp.function_rules LOOP
        EXECUTE format('ALTER TABLE rrp.%I ADD CONSTRAINT %I CHECK (%s)', 'copy_text_' || v.tbl, v.conname, v.rule_text);
    END LOOP;
END $$;

-- 3. RULETEXT
SELECT 'RULETEXT ' || t.tbl
       || ' rules=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl)
       || ' text_differs=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl
              AND NOT EXISTS (SELECT 1 FROM rrp.checks('rrp') x
                              WHERE x.tbl = 'copy_text_' || r.tbl AND x.conname = r.conname AND x.expr = r.expr))
       || ' in_byte_order='
       || (SELECT array_agg(f.conname ORDER BY f.pos) = array_agg(f.conname ORDER BY f.conname COLLATE "C")
           FROM rrp.function_rules f WHERE f.tbl = t.tbl)
       || ' first_test_is_these_rules='
       || (SELECT strpos(t.source, 'IF (' || string_agg(f.rule_text, E') IS NOT FALSE\n       AND (' ORDER BY f.pos)
                                   || E') IS NOT FALSE\n    THEN\n        RETURN true;') > 0
           FROM rrp.function_rules f WHERE f.tbl = t.tbl)
FROM rrp.tables t ORDER BY t.tbl;

-- The two verdicts of a row, as two functions for each table, with the arguments of its row rule function:
-- rrp.verdict_readable_<table>: 'PASS', or the name of the first readable CHECK, in the byte order of the names,
-- that is false; rrp.verdict_function_<table>: 'PASS' when the row rule function returns true, else the constraint
-- name of its check_violation. A row for which a rule raises another error has the verdict 'ERROR <SQLSTATE>'.
DO $$
DECLARE
    v record;
BEGIN
    FOR v IN SELECT t.tbl,
                    (SELECT string_agg(format('%I %s', a.name, a.typ), ', ' ORDER BY a.n)
                     FROM unnest(t.args, t.types) WITH ORDINALITY AS a(name, typ, n)) AS parameters,
                    (SELECT string_agg(format('%I', a.name), ', ' ORDER BY a.n)
                     FROM unnest(t.args) WITH ORDINALITY AS a(name, n)) AS arguments,
                    (SELECT 'CASE ' || string_agg(format('WHEN (%s) IS FALSE THEN %L', r.expr, r.conname), ' '
                                                 ORDER BY r.conname COLLATE "C") || ' ELSE ''PASS'' END'
                     FROM rrp.rules r WHERE r.tbl = t.tbl) AS first_false
             FROM rrp.tables t LOOP
        EXECUTE format(
            'CREATE FUNCTION rrp.%I(%s) RETURNS text LANGUAGE plpgsql AS $verdict$ '
            'BEGIN '
            '    RETURN %s; '
            'EXCEPTION WHEN OTHERS THEN '
            '    RETURN ''ERROR '' || SQLSTATE; '
            'END $verdict$',
            'verdict_readable_' || v.tbl, v.parameters, v.first_false);
        EXECUTE format(
            'CREATE FUNCTION rrp.%I(%s) RETURNS text LANGUAGE plpgsql AS $verdict$ '
            'DECLARE v_name text; '
            'BEGIN '
            '    IF rr.%I(%s) THEN RETURN ''PASS''; END IF; '
            '    RETURN ''NOT TRUE''; '
            'EXCEPTION '
            '    WHEN check_violation THEN '
            '        GET STACKED DIAGNOSTICS v_name = CONSTRAINT_NAME; '
            '        RETURN v_name; '
            '    WHEN OTHERS THEN '
            '        RETURN ''ERROR '' || SQLSTATE; '
            'END $verdict$',
            'verdict_function_' || v.tbl, v.parameters, v.tbl || '_row_rules', v.arguments);
    END LOOP;
END $$;

-- The bases: a base is a row that every rule of its table passes. A table whose rules bind many columns together
-- needs them: on a row of NULLs, the columns of one rule alone break another rule first. Each table has the base
-- 'nulls' (NULL in every column); the others are written here, as the SET list that makes them from a row of NULLs.
CREATE TABLE rrp.base_rows (tbl text NOT NULL, name text NOT NULL, assignments text NOT NULL, PRIMARY KEY (tbl, name));
INSERT INTO rrp.base_rows VALUES
    ('perennial_attempt_queue', 'entry_of_a_send',
     $b$due_at = '2026-12-07 12:00+00', priority = 50, state = 1, attempt = 1, claims = 0, origin = 1, suspect_count = 0, failed_begins = 0$b$),
    ('perennial_task_runs', 'run_of_a_send',
     $b$request_digest = '019af000-0000-7000-8000-000000000001', due_at = '2026-12-07 12:00+00', route_id = 1, priority = 50, max_attempts = 3, origin = 1, answer_limit_kind = 1, invocation = 1, input = '\x00'$b$),
    ('perennial_partition_ranges', 'closed_range',
     $b$lower_id = '07000000-0000-0000-0000-000000000000', upper_id = '08000000-0000-0000-0000-000000000000', closed_at = '2026-12-07 12:00+00', state = 2$b$),
    ('perennial_run_limit_places', 'held_place',
     $b$holder_id = '019af000-0000-7000-8000-000000000001', taken_from = '2026-12-07 12:00+00', place = 1, holder_kind = 1$b$),
    ('perennial_run_limits', 'limit_with_a_reuse_delay',
     $b$place_reuse_after = interval '1 day', place_reuse_from = 1$b$),
    ('perennial_worker_states', 'worker_with_two_children',
     $b$memory_bytes = 104857600, children_memory_bytes = 209715200, cpu_millicores = 250, attempts_running = 3, attempts_claimed = 1, wake_ups_running = 2, seats_isolated = 4, seats_shared_async = 2, seats_shared_thread = 0, seats_down = 0, child_process_count = 2, tasks_without_body_count = 1, telemetry_state = 3, handler_child_state = 1, queue_ids = '{1,2}', child_pids = '{5001,5002}', child_modes = '{2,3}', child_states = '{1,1}', child_occupants = '{12,3}', child_stuck = '{0,0}', child_drain_started_at = '{}', child_drain_deadline = '{}', tasks_without_body = '{7}', hostname = 'host-a', profile_name = 'default', app_databases_without_listen = '{orders}', app_databases_without_listen_since = '{2027-01-15 08:00:00+00}'$b$),
    ('perennial_workflow_run_steps', 'ended_step',
     $b$ended_at = '2026-12-07 12:00+00', step_seq = 7, span_id = 1001, wake_up_span_id = 1002, ended_rank = 3, segment = 1, kind = 1, state = 5, outcome_error_code_id = 19, envelope = '\x03'$b$),
    ('perennial_workflow_run_steps', 'started_step',
     $b$task_run_id = '019af000-0000-7000-8000-000000000001', started_at = '2026-12-07 12:00+00', step_seq = 1, span_id = 1001, wake_up_span_id = 1002, input_rank_bound = 5, remaining_dependencies = 0, succeeded_dependencies = 0, failed_dependencies = 0, kind = 1, state = 3$b$),
    ('perennial_workflow_runs', 'ended_run',
     $b$id = '019af000-0000-7000-8000-000000000001', root_workflow_run_id = '019af000-0000-7000-8000-000000000001', run_trace_id = '019af000-0000-7000-8000-000000000002', started_at = '2026-12-07 12:00+00', due_at = '2026-12-07 12:00+00', ended_at = '2026-12-07 12:00+00', ended_xact_id = 1, workflow_version_id = 1, open_steps = 0, failed_steps = 0, next_ended_rank = 1, segment = 1, segment_first_seq = 0, run_span_id = 1001, state = 7, state_change_seq = 1, form = 2, depth = 0, wake_up_state = 1, wake_up_crash_count = 0, wake_up_suspect_count = 0, wake_up_placement = 1, origin = 1, input = '\x00'$b$),
    ('perennial_workflow_runs', 'new_run',
     $b$id = '019af000-0000-7000-8000-000000000001', root_workflow_run_id = '019af000-0000-7000-8000-000000000001', run_trace_id = '019af000-0000-7000-8000-000000000002', started_at = '2026-12-07 12:00+00', due_at = '2026-12-07 12:00+00', workflow_version_id = 1, open_steps = 0, failed_steps = 0, next_ended_rank = 1, segment = 1, segment_first_seq = 0, run_span_id = 1001, state = 1, state_change_seq = 1, form = 2, depth = 0, wake_up_state = 1, wake_up_crash_count = 0, wake_up_suspect_count = 2, wake_up_placement = 2, origin = 1, input = '\x00'$b$),
    ('perennial_workflow_runs', 'quarantined_run',
     $b$id = '019af000-0000-7000-8000-000000000001', root_workflow_run_id = '019af000-0000-7000-8000-000000000001', run_trace_id = '019af000-0000-7000-8000-000000000002', started_at = '2026-12-07 12:00+00', due_at = '2026-12-07 12:00+00', ending_started_at = '2026-12-07 12:00+00', quarantine_event_seq = 1, quarantined_at = '2026-12-07 12:00+00', workflow_version_id = 1, open_steps = 0, failed_steps = 0, next_ended_rank = 1, segment = 1, segment_first_seq = 0, run_span_id = 1001, state = 5, state_change_seq = 1, quarantine_reason = 4, intended_end = 9, form = 2, depth = 0, wake_up_state = 1, wake_up_crash_count = 0, wake_up_suspect_count = 0, wake_up_placement = 2, origin = 1, ending_task_policy = 1, ending_cause = 10, input = '\x00', quarantine_detail = '\x00'$b$);

-- rrp.bases_<table>: the bases of the table as rows, with the name of each in the column base_name
DO $$
DECLARE
    v record;
BEGIN
    FOR v IN SELECT tbl FROM rrp.tables LOOP
        EXECUTE format('CREATE TABLE rrp.%I (LIKE rd.%I)', 'bases_' || v.tbl, v.tbl);
        EXECUTE format('ALTER TABLE rrp.%I ADD COLUMN base_name text', 'bases_' || v.tbl);
    END LOOP;
    FOR v IN SELECT c.relname, a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
             WHERE c.relnamespace = 'rrp'::regnamespace AND c.relname ~ '^bases_'
               AND a.attnum > 0 AND a.attnotnull AND NOT a.attisdropped LOOP
        EXECUTE format('ALTER TABLE rrp.%I ALTER COLUMN %I DROP NOT NULL', v.relname, v.attname);
    END LOOP;
    FOR v IN SELECT tbl FROM rrp.tables LOOP
        EXECUTE format('INSERT INTO rrp.%I (base_name) VALUES (''nulls'')', 'bases_' || v.tbl);
    END LOOP;
    FOR v IN SELECT tbl, name, assignments FROM rrp.base_rows LOOP
        EXECUTE format('INSERT INTO rrp.%I (base_name) VALUES (%L)', 'bases_' || v.tbl, v.name);
        EXECUTE format('UPDATE rrp.%I SET %s WHERE base_name = %L', 'bases_' || v.tbl, v.assignments, v.name);
    END LOOP;
END $$;

-- The text of a SELECT of rows for the table p_tbl: one column for each argument of its function, under the name
-- and with the type of the argument. A column of p_vary takes its value classes for the rule text p_classes_of;
-- every other column has the value of the base p_base. The rows are every combination of the classes when there
-- are at most p_all, else p_sample random combinations.
CREATE FUNCTION rrp.class_rows(p_tbl text, p_base text, p_vary text[], p_classes_of text, p_all integer, p_sample integer)
    RETURNS TABLE (rows_sql text, combinations numeric, mode text) LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_all boolean;
BEGIN
    SELECT coalesce(round(exp(sum(ln(cardinality(rrp.classes(a.typ, p_classes_of)))))::numeric), 1)
        INTO combinations
    FROM rrp.tables t, unnest(t.args, t.types) AS a(name, typ) WHERE t.tbl = p_tbl AND a.name = ANY (p_vary);
    v_all := combinations <= p_all;
    mode := CASE WHEN v_all THEN 'all' ELSE 'sample' END;
    SELECT 'SELECT '
           || string_agg(
                  CASE WHEN a.name <> ALL (p_vary) THEN format('b.%I', a.name)
                       WHEN v_all THEN format('u%s.v::%s AS %I', a.n, a.typ, a.name)
                       ELSE format('(q%s.k[1 + floor(random() * cardinality(q%s.k))::int])::%s AS %I', a.n, a.n, a.typ, a.name)
                  END, ', ' ORDER BY a.n)
           || format(' FROM rrp.%I b', 'bases_' || p_tbl)
           || CASE WHEN v_all THEN '' ELSE format(' CROSS JOIN generate_series(1, %s) g', p_sample) END
           || string_agg(
                  CASE WHEN a.name <> ALL (p_vary) THEN ''
                       WHEN v_all THEN format(' CROSS JOIN unnest(rrp.classes(%L, %L)) AS u%s(v)', a.typ, p_classes_of, a.n)
                       ELSE format(' CROSS JOIN (SELECT rrp.classes(%L, %L)) AS q%s(k)', a.typ, p_classes_of, a.n)
                  END, '' ORDER BY a.n)
           || format(' WHERE b.base_name = %L', p_base)
        INTO rows_sql
    FROM rrp.tables t, unnest(t.args, t.types) WITH ORDINALITY AS a(name, typ, n) WHERE t.tbl = p_tbl;
    RETURN NEXT;
END $$;

-- Both verdicts for each row of p_rows (the text of a SELECT of rrp.class_rows): the rows, the rows that pass, the
-- rows that the rule p_rule refuses first, the rows whose two verdicts differ, and the smallest row that p_rule
-- refuses first, as the text of its values in the order of the arguments (NULL when it refuses no row first).
CREATE FUNCTION rrp.compare(p_tbl text, p_rows text, p_rule text)
    RETURNS TABLE (row_count bigint, pass bigint, refused_by_rule bigint, mismatches bigint, first_refused text[])
    LANGUAGE plpgsql AS $$
DECLARE
    v_arguments text;
    v_texts text;
BEGIN
    SELECT string_agg(format('%I', a.name), ', ' ORDER BY a.n), string_agg(format('%I::text', a.name), ', ' ORDER BY a.n)
        INTO v_arguments, v_texts
    FROM rrp.tables t, unnest(t.args) WITH ORDINALITY AS a(name, n) WHERE t.tbl = p_tbl;
    RETURN QUERY EXECUTE format(
        'SELECT count(*), count(*) FILTER (WHERE want = ''PASS''), count(*) FILTER (WHERE want = %1$L), '
        '       count(*) FILTER (WHERE want IS DISTINCT FROM got), min(ARRAY[%4$s]) FILTER (WHERE want = %1$L) '
        'FROM (SELECT rrp.%2$I(%3$s) AS want, rrp.%5$I(%3$s) AS got, s.* FROM (%6$s) s) v',
        p_rule, 'verdict_readable_' || p_tbl, v_arguments, v_texts, 'verdict_function_' || p_tbl, p_rows);
END $$;

-- 4. RULEROWS: each rule on each base of its table
SELECT setseed(0.57);
CREATE TABLE rrp.rule_base_rows AS
SELECT r.tbl, r.conname, b.name AS base, cardinality(c.names) AS columns, s.combinations,
       v.row_count, v.pass, v.refused_by_rule, v.mismatches, v.first_refused
FROM rrp.rules r
CROSS JOIN LATERAL (SELECT array_agg(a.attname::text ORDER BY a.attnum) AS names
                    FROM pg_attribute a
                    WHERE a.attrelid = ('rd.' || r.tbl)::regclass AND a.attnum = ANY (r.conkey)) c
JOIN (SELECT tbl, 'nulls' AS name, 40000 AS every, 10000 AS sample FROM rrp.tables
      UNION ALL SELECT tbl, name, 5000, 2000 FROM rrp.base_rows) b ON b.tbl = r.tbl
CROSS JOIN LATERAL rrp.class_rows(r.tbl, b.name, c.names, r.expr, b.every, b.sample) s
CROSS JOIN LATERAL rrp.compare(r.tbl, s.rows_sql, r.conname) v;

CREATE TABLE rrp.rule_rows AS
SELECT tbl, conname, max(columns) AS columns, max(combinations) AS combinations, count(*) AS bases,
       sum(row_count) AS row_count, sum(pass) AS pass, sum(refused_by_rule) AS refused_by_rule,
       sum(mismatches) AS mismatches, min(first_refused) AS first_refused
FROM rrp.rule_base_rows GROUP BY tbl, conname;

SELECT format('RULEROWS %s.%s columns=%s combinations=%s bases=%s rows=%s pass=%s refused_by_this_rule=%s mismatches=%s',
              tbl, conname, columns, combinations, bases, row_count, pass, refused_by_rule, mismatches)
FROM rrp.rule_rows ORDER BY tbl, conname COLLATE "C";

-- 5. RULESAMPLE
SELECT format('RULESAMPLE %s columns=%s combinations=%s mode=%s rows=%s pass=%s mismatches=%s',
              t.tbl, cardinality(t.args), s.combinations, s.mode, v.row_count, v.pass, v.mismatches)
FROM rrp.tables t
CROSS JOIN LATERAL (SELECT string_agg(r.expr, ' ') AS all_rules FROM rrp.rules r WHERE r.tbl = t.tbl) e
CROSS JOIN LATERAL rrp.class_rows(t.tbl, 'nulls', t.args, e.all_rules, 10000, 10000) s
CROSS JOIN LATERAL rrp.compare(t.tbl, s.rows_sql, '') v
ORDER BY t.tbl;

-- The verdict of PostgreSQL for the writes p_writes, in their order, on the row of NULLs of the copy p_copy: 'PASS',
-- or the SQLSTATE and the constraint name of the first refusal. Each write is the SET list of an UPDATE of that row.
-- The copy keeps its row of NULLs: every write of the call is undone.
CREATE FUNCTION rrp.write_verdict(p_copy text, p_writes text[]) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_write text;
    v_rows bigint;
    v_state text;
    v_name text;
BEGIN
    FOREACH v_write IN ARRAY p_writes LOOP
        EXECUTE format('UPDATE rrp.%I SET %s', p_copy, v_write);
        GET DIAGNOSTICS v_rows = ROW_COUNT;
        IF v_rows <> 1 THEN
            RAISE EXCEPTION 'rrp.write_verdict: the copy % has % rows, not its one row of NULLs', p_copy, v_rows;
        END IF;
    END LOOP;
    RAISE EXCEPTION USING ERRCODE = 'RR001', MESSAGE = 'rrp.write_verdict: the undo of the writes that passed';
EXCEPTION
    WHEN check_violation THEN
        GET STACKED DIAGNOSTICS v_state = RETURNED_SQLSTATE, v_name = CONSTRAINT_NAME;
        RETURN v_state || ' ' || v_name;
    WHEN SQLSTATE 'RR001' THEN
        RETURN 'PASS';
END $$;

-- 6. RULENULLS, RULEBASE
SELECT format('RULENULLS %s readable=[%s] row_rules=[%s] same_verdict=%s', n.tbl, n.readable, n.row_rules,
              (n.readable = n.row_rules)::text)
FROM (SELECT t.tbl,
             rrp.write_verdict('copy_readable_' || t.tbl, ARRAY[format('%I = NULL', t.args[1])]) AS readable,
             rrp.write_verdict('copy_row_rules_' || t.tbl, ARRAY[format('%I = NULL', t.args[1])]) AS row_rules
      FROM rrp.tables t) n
ORDER BY n.tbl;

SELECT format('RULEBASE %s.%s readable=%s row_rules=%s', b.tbl, b.name,
              rrp.write_verdict('copy_readable_' || b.tbl, ARRAY[b.assignments]),
              rrp.write_verdict('copy_row_rules_' || b.tbl, ARRAY[b.assignments]))
FROM rrp.base_rows b ORDER BY b.tbl, b.name;

-- RULEWITNESS: a write on a base of the table. assignments: the columns that the write sets on that base, as the
-- SET list of an UPDATE.
CREATE TABLE rrp.witness (tbl text NOT NULL, conname text NOT NULL, source text NOT NULL, base text NOT NULL,
                          assignments text NOT NULL);

-- the smallest row of 4 that each rule refuses first: every column of it is set
INSERT INTO rrp.witness
SELECT w.tbl, w.conname, 'generated', 'nulls',
       (SELECT string_agg(format('%I = %s::%s', a.name, quote_nullable(a.val), a.typ), ', ' ORDER BY a.n)
        FROM unnest(t.args, t.types, w.first_refused) WITH ORDINALITY AS a(name, typ, val, n))
FROM rrp.rule_rows w JOIN rrp.tables t USING (tbl) WHERE w.first_refused IS NOT NULL;

-- The written rows: the rules that no row of 4 breaks first, or that only a random combination of 4 can break first.
-- A value over a length bound of 255 MiB is not a value class. Each row here passes every rule before its own.
INSERT INTO rrp.witness VALUES
    ('perennial_task_run_ends', 'perennial_task_run_ends_attempt_range', 'written', 'nulls',
     $w$final_attempt = 0, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 10, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 12:00+00'$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_began_before_end', 'written', 'nulls',
     $w$final_attempt = 1, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 10, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 13:00+00', ended_at = '2026-12-07 12:00+00'$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_ended_how_known', 'written', 'nulls',
     $w$final_attempt = 1, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 15, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 12:00+00'$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_error_data_length', 'written', 'nulls',
     $w$outcome = 2, error_code_id = 1, error_data = convert_to(repeat('a', 268435457), 'SQL_ASCII')$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_expiry_never_began', 'written', 'nulls',
     $w$ended_by = 5, outcome = 1$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_outcome_known', 'written', 'nulls',
     $w$outcome = 5, error_code_id = 1$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_refused_never_began', 'written', 'nulls',
     $w$ended_by = 8, final_attempt = 1, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 10, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 12:00+00'$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_result_by_outcome', 'written', 'nulls',
     $w$outcome = 2, error_code_id = 1, result = '\x00'$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_result_length', 'written', 'nulls',
     $w$outcome = 1, result = convert_to(repeat('a', 267386881), 'SQL_ASCII')$w$),
    ('perennial_task_run_ends', 'perennial_task_run_ends_stop_ends_cancelled', 'written', 'nulls',
     $w$ended_by = 3, outcome = 2, error_code_id = 1$w$),
    ('perennial_task_run_superseded_attempts', 'perennial_task_run_superseded_attempts_error_data_length', 'written', 'nulls',
     $w$error_data = convert_to(repeat('a', 268435457), 'SQL_ASCII')$w$),
    ('perennial_task_runs', 'perennial_task_runs_input_length', 'written', 'nulls',
     $w$input = convert_to(repeat('a', 267386881), 'SQL_ASCII')$w$),
    ('perennial_task_runs', 'perennial_task_runs_schedule_by_origin', 'written', 'nulls',
     $w$origin = 1, request_digest = '019af000-0000-7000-8000-000000000001', schedule_name_id = 1$w$),
    ('perennial_task_runs', 'perennial_task_runs_step_by_origin', 'written', 'nulls',
     $w$origin = 1, request_digest = '019af000-0000-7000-8000-000000000001', step_seq = 1$w$),
    ('perennial_caller_commands', 'perennial_caller_commands_payload_length', 'written', 'nulls',
     $w$kind = 1, state = 1, payload = convert_to(repeat('a', 268435457), 'SQL_ASCII')$w$),
    ('perennial_workflow_run_signals', 'perennial_workflow_run_signals_payload_length', 'written', 'nulls',
     $w$accept_answer = 1, payload = convert_to(repeat('a', 267386881), 'SQL_ASCII')$w$),
    ('perennial_workflow_run_steps', 'perennial_workflow_run_steps_envelope_length', 'written', 'nulls',
     $w$started_at = '2026-12-07 12:00+00', ended_at = '2026-12-07 12:00+00', ended_rank = 1, step_seq = 1, span_id = 1001, wake_up_span_id = 1002, segment = 1, kind = 9, state = 4, envelope = convert_to(repeat('a', 268435457), 'SQL_ASCII')$w$),
    ('perennial_workflow_run_steps', 'perennial_workflow_run_steps_succeeded_has_value', 'written', 'nulls',
     $w$ended_at = '2026-12-07 12:00+00', ended_rank = 1, step_seq = 1, span_id = 1001, wake_up_span_id = 1002, segment = 1, kind = 9, state = 4$w$),
    ('perennial_workflow_run_steps', 'perennial_workflow_run_steps_static_input_length', 'written', 'nulls',
     $w$task_run_id = '019af000-0000-7000-8000-000000000001', started_at = '2026-12-07 12:00+00', step_seq = 1, span_id = 1001, wake_up_span_id = 1002, segment = 1, kind = 2, state = 3, static_input = convert_to(repeat('a', 267386881), 'SQL_ASCII')$w$),
    ('perennial_workflow_runs', 'perennial_workflow_runs_input_length', 'written', 'new_run',
     $w$input = convert_to(repeat('a', 267386881), 'SQL_ASCII')$w$),
    ('perennial_workflow_runs', 'perennial_workflow_runs_result_or_error_length', 'written', 'ended_run',
     $w$result_or_error = convert_to(repeat('a', 268435457), 'SQL_ASCII')$w$);

-- a write on the base 'nulls' is the write alone; on another base, the base is written first
CREATE TABLE rrp.witness_verdicts AS
SELECT w.tbl, w.conname, w.source, v.readable, v.row_rules
FROM rrp.witness w
CROSS JOIN LATERAL (SELECT CASE w.base WHEN 'nulls' THEN ARRAY[w.assignments]
                           ELSE ARRAY[(SELECT b.assignments FROM rrp.base_rows b WHERE b.tbl = w.tbl AND b.name = w.base),
                                      w.assignments] END AS writes) s
CROSS JOIN LATERAL (SELECT rrp.write_verdict('copy_readable_' || w.tbl, s.writes) AS readable,
                           rrp.write_verdict('copy_row_rules_' || w.tbl, s.writes) AS row_rules) v;

SELECT format('RULEWITNESS %s.%s source=%s readable=[%s] row_rules=[%s] refused_alike_under_the_rule_name=%s',
              tbl, conname, source, readable, row_rules,
              (readable = '23514 ' || conname AND row_rules = '23514 ' || conname)::text)
FROM rrp.witness_verdicts ORDER BY tbl, conname COLLATE "C", source;

-- 7. RULEREFUSED
SELECT 'RULEREFUSED rules=' || count(*)
       || ' refused_by_a_generated_row=' || count(*) FILTER (WHERE by_generated)
       || ' refused_by_a_written_row_only=' || count(*) FILTER (WHERE by_written AND NOT by_generated)
       || ' not_refused=' || count(*) FILTER (WHERE NOT by_written AND NOT by_generated)
FROM (SELECT EXISTS (SELECT 1 FROM rrp.witness_verdicts w
                     WHERE w.tbl = r.tbl AND w.conname = r.conname AND w.source = 'generated'
                       AND w.readable = '23514 ' || r.conname AND w.row_rules = w.readable) AS by_generated,
             EXISTS (SELECT 1 FROM rrp.witness_verdicts w
                     WHERE w.tbl = r.tbl AND w.conname = r.conname AND w.source = 'written'
                       AND w.readable = '23514 ' || r.conname AND w.row_rules = w.readable) AS by_written
      FROM rrp.rules r) x;
SELECT 'RULENOTREFUSED ' || r.tbl || '.' || r.conname
FROM rrp.rules r
WHERE NOT EXISTS (SELECT 1 FROM rrp.witness_verdicts w
                  WHERE w.tbl = r.tbl AND w.conname = r.conname
                    AND w.readable = '23514 ' || r.conname AND w.row_rules = w.readable)
ORDER BY r.tbl, r.conname COLLATE "C";

-- 8. RULESHORT
-- the tests of each short test: those that stand alone in one line of the function, and the rest, one on a line
CREATE TABLE rrp.short_tests AS
SELECT s.tbl, s.short_test, s.test,
       CASE WHEN EXISTS (SELECT 1 FROM rrp.function_rules f
                         WHERE f.tbl = s.tbl AND s.test = '(' || f.rule_text || ') IS NOT FALSE') THEN 'kept rule'
            WHEN s.test ~ '^[a-z_]+ = [0-9]+$' THEN 'number'
            WHEN s.test ~ '^[a-z_]+ IS NOT NULL$' THEN 'value'
            WHEN s.test ~ '^pg_catalog\.num_nonnulls\([a-z_]+(, [a-z_]+)*\) = 0$' THEN 'null'
            ELSE 'unknown' END AS form
FROM (SELECT t.tbl, m.n AS short_test, x.test
      FROM rrp.tables t
      CROSS JOIN LATERAL regexp_matches(
          t.source,
          '    -- Short test: [^\n]*?\n    (?:IF|ELSIF) ([^\n]*) THEN\n        IF (.*?)\n        THEN\n            RETURN true;\n        END IF;\n',
          'g') WITH ORDINALITY AS m(found, n)
      CROSS JOIN LATERAL unnest(string_to_array(m.found[1], ' AND ')
                                || regexp_split_to_array(m.found[2], '\n           AND ')) AS x(test)) s;

-- the columns that a short test fixes, each with every value that the short test lets pass
CREATE TABLE rrp.short_columns (
    tbl text NOT NULL, short_test bigint NOT NULL, col text NOT NULL, typ text NOT NULL, passing text[] NOT NULL,
    PRIMARY KEY (tbl, short_test, col)
);
INSERT INTO rrp.short_columns
SELECT s.tbl, s.short_test, a.name, a.typ,
       CASE s.form WHEN 'number' THEN ARRAY[split_part(s.test, ' = ', 2)]
                   WHEN 'value' THEN array_remove(rrp.classes(a.typ, e.all_rules), NULL)
                   ELSE ARRAY[NULL::text] END
FROM rrp.short_tests s
JOIN rrp.tables t USING (tbl)
CROSS JOIN LATERAL unnest(t.args, t.types) AS a(name, typ)
CROSS JOIN LATERAL (SELECT string_agg(r.expr, ' ') AS all_rules FROM rrp.rules r WHERE r.tbl = s.tbl) e
WHERE s.form IN ('number', 'value', 'null')
  AND a.name = ANY (CASE s.form WHEN 'null' THEN string_to_array(substring(s.test FROM '\((.*)\)'), ', ')
                                ELSE ARRAY[split_part(s.test, ' ', 1)] END);

-- The rows for the rule p_expr, which reads the columns p_columns: every combination of the values that the short test
-- lets pass, and the rows for which the rule is false. A column that the short test does not fix takes every value class
-- and NULL. No row when one of the columns is no argument of the function.
CREATE FUNCTION rrp.left_out_rule(p_tbl text, p_short_test bigint, p_columns text[], p_expr text)
    RETURNS TABLE (row_count bigint, broken bigint) LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_columns integer;
    v_rows text;
BEGIN
    SELECT count(*),
           'SELECT ' || string_agg(format('u%s.v::%s AS %I', c.n, c.typ, c.col), ', ' ORDER BY c.n)
           || ' FROM ' || string_agg(format('unnest(%L::text[]) AS u%s(v)', c.passing, c.n), ' CROSS JOIN ' ORDER BY c.n)
        INTO v_columns, v_rows
    FROM (SELECT a.name AS col, a.typ, coalesce(f.passing, rrp.classes(a.typ, e.all_rules)) AS passing,
                 row_number() OVER (ORDER BY a.name) AS n
          FROM rrp.tables t
          CROSS JOIN LATERAL unnest(t.args, t.types) AS a(name, typ)
          CROSS JOIN LATERAL (SELECT string_agg(r.expr, ' ') AS all_rules FROM rrp.rules r WHERE r.tbl = t.tbl) e
          LEFT JOIN rrp.short_columns f ON f.tbl = t.tbl AND f.short_test = p_short_test AND f.col = a.name
          WHERE t.tbl = p_tbl AND a.name = ANY (p_columns)) c;
    IF v_columns <> cardinality(p_columns) THEN
        RETURN QUERY SELECT 0::bigint, 0::bigint;
        RETURN;
    END IF;
    RETURN QUERY EXECUTE format('SELECT count(*), count(*) FILTER (WHERE (%s) IS FALSE) FROM (%s) s', p_expr, v_rows);
END $$;

SELECT format('RULESHORT %s short_test=%s tests=%s kept_rules=%s left_out_rules=%s rows=%s unknown_tests=%s unproven=%s broken=%s',
              s.tbl, s.short_test, s.tests, s.kept, l.left_out, l.row_count, s.unknown, l.unproven, l.broken)
FROM (SELECT tbl, short_test, count(*) AS tests, count(*) FILTER (WHERE form = 'kept rule') AS kept,
             count(*) FILTER (WHERE form = 'unknown') AS unknown
      FROM rrp.short_tests GROUP BY tbl, short_test) s
CROSS JOIN LATERAL (
    SELECT count(*) AS left_out, sum(v.row_count) AS row_count, count(*) FILTER (WHERE v.row_count = 0) AS unproven,
           sum(v.broken) AS broken
    FROM rrp.rules r
    JOIN rrp.function_rules f ON f.tbl = r.tbl AND f.conname = r.conname
    CROSS JOIN LATERAL (SELECT array_agg(a.attname::text) AS names FROM pg_attribute a
                        WHERE a.attrelid = ('rd.' || r.tbl)::regclass AND a.attnum = ANY (r.conkey)) c
    CROSS JOIN LATERAL rrp.left_out_rule(r.tbl, s.short_test, c.names, r.expr) v
    WHERE r.tbl = s.tbl
      AND NOT EXISTS (SELECT 1 FROM rrp.short_tests k WHERE k.tbl = s.tbl AND k.short_test = s.short_test
                          AND k.test = '(' || f.rule_text || ') IS NOT FALSE')) l
ORDER BY s.tbl, s.short_test;
