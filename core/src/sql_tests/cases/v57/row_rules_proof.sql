-- test suite: each row rule function of 0002_row_rules.sql refuses exactly the rows that the readable CHECKs of its
-- table refuse, and names the same constraint. Run in a database with two schemas: rd (the schema) and rr (the
-- schema, then the compact form, then the row rules).
--
-- The verdict of a row for a table is 'PASS', or the name of the first CHECK, in the byte order of the names, whose
-- expression is false. PostgreSQL tests the CHECKs of a table in that order, so it is the constraint that a write of
-- the row names. The readable verdict comes from the stored CHECKs of the readable schema (pg_get_expr); the verdict
-- of a function comes from a call of it: 'PASS' when it returns true, else the constraint name of the
-- check_violation that it raises.
-- 1. RULETABLES, RULENAMES: the tables that have a row rule function; per table the CHECK names of the readable
-- table, the constraint names that the function can raise, and the CHECKs that the table still has.
-- 2. RULECALL: the one CHECK of the table calls the function with the columns that are its arguments, in the order
-- of the arguments, and each argument has the type of its column.
-- 3. RULETEXT: each rule text of the function, stored as a CHECK of a copy of the table, is the same stored
-- expression as the readable CHECK of its name; the rules are in the byte order of the names; the first test of the
-- function is the AND of these rule texts, each one IS NOT FALSE.
-- 4. RULEROWS: per rule, rows over the value classes (check_proof.classes) of the columns that the rule reads, with
-- NULL in every other column: every combination when there are at most 40,000, else 40,000 random combinations.
-- Each line gives the rows, the rows that pass, the rows that this rule refuses first, and the rows whose two
-- verdicts differ.
-- 5. RULESAMPLE: per table, rows over the value classes of every column that a rule reads: every combination when
-- there are at most 20,000, else 20,000 random combinations.
-- 6. RULENULLS, RULEWITNESS: real writes. Each table has two copies with its columns and its CHECKs and nothing
-- else: one with the readable CHECKs, one with the CHECK that calls the function. A copy holds one row with NULL in
-- every column; a write sets columns of that row. RULENULLS writes the row of NULLs again: both copies take it.
-- RULEWITNESS writes, for each rule, a row that this rule refuses first: the smallest such row of 4, and a written
-- row where 4 has none. Both copies refuse it with SQLSTATE 23514 and the name of the rule.
-- 7. RULEREFUSED: the rules with a refused write of 6, and the rules without one.
\set ON_ERROR_STOP on
-- check_proof.checks (the stored CHECKs of a schema) and check_proof.classes (the value classes of a column)
\ir check_proof_lib.sql
CREATE SCHEMA rrp;
SET search_path = rrp;

-- the tables with a row rule function: the arguments of the function (the columns that a rule reads) with their
-- types, its source, and the stored text of the CHECK of the table that calls it
CREATE TABLE rrp.tables AS
SELECT c.relname::text AS tbl, p.proargnames::text[] AS args,
       ARRAY(SELECT format_type(u.t, NULL) FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY AS u(t, o) ORDER BY u.o) AS types,
       p.prosrc AS source, pg_get_expr(k.conbin, k.conrelid) AS call
FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_proc p ON p.pronamespace = n.oid AND p.proname = c.relname || '_row_rules'
WHERE n.nspname = 'rr' AND k.contype = 'c' AND k.conname = c.relname || '_row_rules' AND NOT c.relispartition;

-- the rules: the stored CHECKs of the readable tables that have a row rule function
CREATE TABLE rrp.rules AS
SELECT r.tbl, r.conname, r.expr, r.conkey FROM check_proof.checks('rd') r JOIN rrp.tables t USING (tbl);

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
       || ' rules=' || (SELECT count(*) FROM rrp.rules);

SELECT 'RULENAMES ' || t.tbl
       || ' readable=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl)
       || ' in_function=' || (SELECT count(*) FROM rrp.raised f WHERE f.tbl = t.tbl)
       || ' missing_in_function=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl
              AND NOT EXISTS (SELECT 1 FROM rrp.raised f WHERE f.tbl = r.tbl AND f.conname = r.conname))
       || ' unknown_in_function=' || (SELECT count(*) FROM rrp.raised f WHERE f.tbl = t.tbl
              AND NOT EXISTS (SELECT 1 FROM rrp.rules r WHERE r.tbl = f.tbl AND r.conname = f.conname))
       || ' checks_of_the_table=' || (SELECT count(*) FROM check_proof.checks('rr') k WHERE k.tbl = t.tbl)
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

-- the copies of each table: text_ (the columns, and each rule text of the function as a CHECK), readable_ (the
-- columns and the readable CHECKs) and row_rules_ (the columns and the CHECK that calls the function). The last two
-- take NULL in every column and hold one row of NULLs.
DO $$
DECLARE
    v record;
BEGIN
    FOR v IN SELECT tbl FROM rrp.tables LOOP
        EXECUTE format('CREATE TABLE rrp.%I (LIKE rd.%I)', 'text_' || v.tbl, v.tbl);
        EXECUTE format('CREATE TABLE rrp.%I (LIKE rd.%I INCLUDING CONSTRAINTS)', 'readable_' || v.tbl, v.tbl);
        EXECUTE format('CREATE TABLE rrp.%I (LIKE rr.%I INCLUDING CONSTRAINTS)', 'row_rules_' || v.tbl, v.tbl);
    END LOOP;
    FOR v IN SELECT tbl, conname, rule_text FROM rrp.function_rules LOOP
        EXECUTE format('ALTER TABLE rrp.%I ADD CONSTRAINT %I CHECK (%s)', 'text_' || v.tbl, v.conname, v.rule_text);
    END LOOP;
    FOR v IN SELECT c.relname, a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
             WHERE c.relnamespace = 'rrp'::regnamespace AND c.relname ~ '^(readable|row_rules)_'
               AND a.attnum > 0 AND a.attnotnull AND NOT a.attisdropped LOOP
        EXECUTE format('ALTER TABLE rrp.%I ALTER COLUMN %I DROP NOT NULL', v.relname, v.attname);
    END LOOP;
    FOR v IN SELECT tbl FROM rrp.tables LOOP
        EXECUTE format('INSERT INTO rrp.%I DEFAULT VALUES', 'readable_' || v.tbl);
        EXECUTE format('INSERT INTO rrp.%I DEFAULT VALUES', 'row_rules_' || v.tbl);
    END LOOP;
END $$;

-- 3. RULETEXT
SELECT 'RULETEXT ' || t.tbl
       || ' rules=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl)
       || ' text_differs=' || (SELECT count(*) FROM rrp.rules r WHERE r.tbl = t.tbl
              AND NOT EXISTS (SELECT 1 FROM check_proof.checks('rrp') x
                              WHERE x.tbl = 'text_' || r.tbl AND x.conname = r.conname AND x.expr = r.expr))
       || ' in_byte_order='
       || (SELECT array_agg(f.conname ORDER BY f.pos) = array_agg(f.conname ORDER BY f.conname COLLATE "C")
           FROM rrp.function_rules f WHERE f.tbl = t.tbl)
       || ' first_test_is_these_rules='
       || (SELECT strpos(t.source, 'IF (' || string_agg(f.rule_text, E') IS NOT FALSE\n       AND (' ORDER BY f.pos)
                                   || E') IS NOT FALSE\n    THEN\n        RETURN true;') > 0
           FROM rrp.function_rules f WHERE f.tbl = t.tbl)
FROM rrp.tables t ORDER BY t.tbl;

-- the readable verdict of a row of the table, as an expression over its columns
CREATE FUNCTION rrp.readable_verdict(p_tbl text) RETURNS text LANGUAGE sql STABLE AS $$
    SELECT 'CASE ' || string_agg(format('WHEN (%s) IS FALSE THEN %L', expr, conname), ' ' ORDER BY conname COLLATE "C")
           || ' ELSE ''PASS'' END'
    FROM rrp.rules WHERE tbl = p_tbl $$;

-- the verdict of the row rule function of each table: one function rrp.verdict_<table> with the same arguments
DO $$
DECLARE
    v record;
BEGIN
    FOR v IN SELECT t.tbl,
                    (SELECT string_agg(format('%I %s', a.name, a.typ), ', ' ORDER BY a.n)
                     FROM unnest(t.args, t.types) WITH ORDINALITY AS a(name, typ, n)) AS parameters,
                    (SELECT string_agg(format('%I', a.name), ', ' ORDER BY a.n)
                     FROM unnest(t.args) WITH ORDINALITY AS a(name, n)) AS arguments
             FROM rrp.tables t LOOP
        EXECUTE format(
            'CREATE FUNCTION rrp.%I(%s) RETURNS text LANGUAGE plpgsql AS $verdict$ '
            'DECLARE v_name text; '
            'BEGIN '
            '    IF rr.%I(%s) THEN RETURN ''PASS''; END IF; '
            '    RETURN ''NOT TRUE''; '
            'EXCEPTION WHEN check_violation THEN '
            '    GET STACKED DIAGNOSTICS v_name = CONSTRAINT_NAME; '
            '    RETURN v_name; '
            'END $verdict$',
            'verdict_' || v.tbl, v.parameters, v.tbl || '_row_rules', v.arguments);
    END LOOP;
END $$;

-- The text of a SELECT of rows for the table p_tbl: one column for each argument of its function, under the name
-- and with the type of the argument. A column of p_vary takes its value classes for the rule text p_classes_of;
-- every other column is NULL. The rows are every combination of the classes when there are at most p_cap, else
-- p_cap random combinations.
CREATE FUNCTION rrp.class_rows(p_tbl text, p_vary text[], p_classes_of text, p_cap integer)
    RETURNS TABLE (rows_sql text, combinations numeric, mode text) LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_all boolean;
BEGIN
    SELECT coalesce(round(exp(sum(ln(cardinality(check_proof.classes(a.typ, p_classes_of)))))::numeric), 1)
        INTO combinations
    FROM rrp.tables t, unnest(t.args, t.types) AS a(name, typ) WHERE t.tbl = p_tbl AND a.name = ANY (p_vary);
    v_all := combinations <= p_cap;
    mode := CASE WHEN v_all THEN 'all' ELSE 'sample' END;
    SELECT 'SELECT '
           || string_agg(
                  CASE WHEN a.name <> ALL (p_vary) THEN format('NULL::%s AS %I', a.typ, a.name)
                       WHEN v_all THEN format('u%s.v::%s AS %I', a.n, a.typ, a.name)
                       ELSE format('(k%s[1 + floor(random() * cardinality(k%s))::int])::%s AS %I', a.n, a.n, a.typ, a.name)
                  END, ', ' ORDER BY a.n)
           || ' FROM ' || CASE WHEN v_all THEN '(SELECT 1) one' ELSE format('generate_series(1, %s) g', p_cap) END
           || string_agg(
                  CASE WHEN a.name <> ALL (p_vary) THEN ''
                       WHEN v_all THEN format(' CROSS JOIN unnest(check_proof.classes(%L, %L)) AS u%s(v)',
                                              a.typ, p_classes_of, a.n)
                       ELSE format(', check_proof.classes(%L, %L) AS k%s', a.typ, p_classes_of, a.n)
                  END, '' ORDER BY a.n)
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
        '       count(*) FILTER (WHERE want IS DISTINCT FROM got), min(ARRAY[%5$s]) FILTER (WHERE want = %1$L) '
        'FROM (SELECT %2$s AS want, rrp.%3$I(%4$s) AS got, s.* FROM (%6$s) s) v',
        p_rule, rrp.readable_verdict(p_tbl), 'verdict_' || p_tbl, v_arguments, v_texts, p_rows);
END $$;

-- 4. RULEROWS
SELECT setseed(0.57);
CREATE TABLE rrp.rule_rows AS
SELECT r.tbl, r.conname, cardinality(c.names) AS columns, s.combinations, s.mode,
       v.row_count, v.pass, v.refused_by_rule, v.mismatches, v.first_refused
FROM rrp.rules r
CROSS JOIN LATERAL (SELECT array_agg(a.attname::text ORDER BY a.attnum) AS names
                    FROM pg_attribute a
                    WHERE a.attrelid = ('rd.' || r.tbl)::regclass AND a.attnum = ANY (r.conkey)) c
CROSS JOIN LATERAL rrp.class_rows(r.tbl, c.names, r.expr, 40000) s
CROSS JOIN LATERAL rrp.compare(r.tbl, s.rows_sql, r.conname) v;

SELECT format('RULEROWS %s.%s columns=%s combinations=%s mode=%s rows=%s pass=%s refused_by_this_rule=%s mismatches=%s',
              tbl, conname, columns, combinations, mode, row_count, pass, refused_by_rule, mismatches)
FROM rrp.rule_rows ORDER BY tbl, conname COLLATE "C";

-- 5. RULESAMPLE
SELECT format('RULESAMPLE %s columns=%s combinations=%s mode=%s rows=%s pass=%s mismatches=%s',
              t.tbl, cardinality(t.args), s.combinations, s.mode, v.row_count, v.pass, v.mismatches)
FROM rrp.tables t
CROSS JOIN LATERAL (SELECT string_agg(r.expr, ' ') AS all_rules FROM rrp.rules r WHERE r.tbl = t.tbl) e
CROSS JOIN LATERAL rrp.class_rows(t.tbl, t.args, e.all_rules, 20000) s
CROSS JOIN LATERAL rrp.compare(t.tbl, s.rows_sql, '') v
ORDER BY t.tbl;

-- The verdict of PostgreSQL for a write that sets columns of the row of NULLs of the copy p_copy: 'PASS', or the
-- SQLSTATE and the constraint name of the refusal. The copy keeps its row of NULLs: a write that passes is undone.
CREATE FUNCTION rrp.write_verdict(p_copy text, p_assignments text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_rows bigint;
    v_state text;
    v_name text;
BEGIN
    EXECUTE format('UPDATE rrp.%I SET %s', p_copy, p_assignments);
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    IF v_rows <> 1 THEN
        RAISE EXCEPTION 'rrp.write_verdict: the copy % has % rows, not its one row of NULLs', p_copy, v_rows;
    END IF;
    RAISE EXCEPTION USING ERRCODE = 'RR001', MESSAGE = 'rrp.write_verdict: the undo of a write that passed';
EXCEPTION
    WHEN check_violation THEN
        GET STACKED DIAGNOSTICS v_state = RETURNED_SQLSTATE, v_name = CONSTRAINT_NAME;
        RETURN v_state || ' ' || v_name;
    WHEN SQLSTATE 'RR001' THEN
        RETURN 'PASS';
END $$;

-- 6. RULENULLS
SELECT format('RULENULLS %s readable=%s row_rules=%s', t.tbl,
              rrp.write_verdict('readable_' || t.tbl, format('%I = NULL', t.args[1])),
              rrp.write_verdict('row_rules_' || t.tbl, format('%I = NULL', t.args[1])))
FROM rrp.tables t ORDER BY t.tbl;

-- RULEWITNESS: the columns that a write sets, as the SET list of an UPDATE
CREATE TABLE rrp.witness (tbl text NOT NULL, conname text NOT NULL, source text NOT NULL, assignments text NOT NULL);

INSERT INTO rrp.witness
SELECT w.tbl, w.conname, 'generated',
       (SELECT string_agg(format('%I = %s::%s', a.name, quote_nullable(a.val), a.typ), ', ' ORDER BY a.n)
        FROM unnest(t.args, t.types, w.first_refused) WITH ORDINALITY AS a(name, typ, val, n))
FROM rrp.rule_rows w JOIN rrp.tables t USING (tbl) WHERE w.first_refused IS NOT NULL;

-- The written rows: the rules that no row of 4 breaks first. A value over a length bound is not a value class, and
-- with NULL in every other column a rule before it in the order refuses the row. Each row here passes every rule
-- before its own.
INSERT INTO rrp.witness VALUES
    ('horsies_task_run_ends', 'horsies_task_run_ends_attempt_range', 'written',
     $w$final_attempt = 0, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 10, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 12:00+00'$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_began_before_end', 'written',
     $w$final_attempt = 1, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 10, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 13:00+00', ended_at = '2026-12-07 12:00+00'$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_ended_how_known', 'written',
     $w$final_attempt = 1, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 15, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 12:00+00'$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_error_data_length', 'written',
     $w$outcome = 2, error_code_id = 1, error_data = convert_to(repeat('a', 269484033), 'SQL_ASCII')$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_expiry_never_began', 'written',
     $w$ended_by = 5, outcome = 1$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_message_length', 'written',
     $w$error_message = repeat('x', 65537)$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_outcome_known', 'written',
     $w$outcome = 5, error_code_id = 1$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_refused_never_began', 'written',
     $w$ended_by = 8, final_attempt = 1, claims = 1, claim_generation = 1, worker_id = 1, ended_how = 10, claimed_at = '2026-12-07 11:00+00', began_at = '2026-12-07 12:00+00'$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_result_by_outcome', 'written',
     $w$outcome = 2, error_code_id = 1, result = '\x00'$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_result_length', 'written',
     $w$outcome = 1, result = convert_to(repeat('a', 268435457), 'SQL_ASCII')$w$),
    ('horsies_task_run_ends', 'horsies_task_run_ends_stop_ends_cancelled', 'written',
     $w$ended_by = 3, outcome = 2, error_code_id = 1$w$),
    ('horsies_task_run_superseded_attempts', 'horsies_task_run_superseded_attempts_error_data_length', 'written',
     $w$error_data = convert_to(repeat('a', 269484033), 'SQL_ASCII')$w$),
    ('horsies_task_run_superseded_attempts', 'horsies_task_run_superseded_attempts_message_length', 'written',
     $w$error_message = repeat('x', 65537)$w$),
    ('horsies_task_runs', 'horsies_task_runs_input_length', 'written',
     $w$input = convert_to(repeat('a', 268435457), 'SQL_ASCII')$w$),
    ('horsies_task_runs', 'horsies_task_runs_schedule_by_origin', 'written',
     $w$origin = 1, request_digest = '019af000-0000-7000-8000-000000000001', schedule_name_id = 1$w$),
    ('horsies_task_runs', 'horsies_task_runs_step_by_origin', 'written',
     $w$origin = 1, request_digest = '019af000-0000-7000-8000-000000000001', step_seq = 1$w$),
    ('horsies_task_runs', 'horsies_task_runs_trace_carrier_length', 'written',
     $w$trace_carrier = repeat('x', 4097)$w$);

CREATE TABLE rrp.witness_verdicts AS
SELECT w.tbl, w.conname, w.source,
       rrp.write_verdict('readable_' || w.tbl, w.assignments) AS readable,
       rrp.write_verdict('row_rules_' || w.tbl, w.assignments) AS row_rules
FROM rrp.witness w;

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
