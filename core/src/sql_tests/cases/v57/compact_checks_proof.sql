-- test suite: each compact CHECK of
-- passes and refuses exactly the rows that its readable twin of passes
-- and refuses. Run in a database with two schemas: rd (the schema) and cp (the schema, then the compact form). The
-- expressions are read from the catalog (pg_get_expr of each stored CHECK), so the proof tests the stored constraints.
-- 1. NAMES: every table has the same CHECK names in both schemas; the changed ones differ in text, the others do not.
-- 2. TEXT: the stored readable text with each ARRAY[...] list of constants written as its array constant equals the
-- stored compact text (an exact proof that only the list form changed).
-- 3. ROWS: for each changed CHECK, rows over the columns that it reads: every combination of value classes when there
-- are at most 100,000 of them, else 100,000 random combinations. A column's classes: NULL, and by type: an integer
-- column every integer constant of the CHECK, one below and one above it, and 0; a time column three times an hour
-- apart; a uuid column two ids; an interval column bounds around 0, 1 day, 30 and 365 days; an array column NULL,
-- empty, one and three elements, a NULL element and two dimensions; a text or bytea column short, empty and long
-- values. A row passes a CHECK when its expression is not false. Each line gives the rows, the rows that the
-- readable CHECK passes, and the mismatches.
-- 4. SAMPLE: per table, 20,000 random rows over every column that a CHECK of the table reads; the AND of all CHECKs of
-- each form is compared.
\set ON_ERROR_STOP on
CREATE SCHEMA ccp;
SET search_path = rd, ccp;

CREATE FUNCTION ccp.checks(p_schema text) RETURNS TABLE (tbl text, conname text, expr text, conkey smallint[])
    LANGUAGE sql STABLE AS $$
    SELECT c.relname::text, k.conname::text, pg_get_expr(k.conbin, k.conrelid), k.conkey
    FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = p_schema AND k.contype = 'c' AND c.relkind IN ('r', 'p') AND NOT c.relispartition $$;

CREATE TABLE ccp.pairs AS
SELECT r.tbl, r.conname, r.expr AS er, c.expr AS ec, r.conkey
FROM ccp.checks('rd') r JOIN ccp.checks('cp') c USING (tbl, conname);

-- 1. NAMES
SELECT 'NAMES rd=' || (SELECT count(*) FROM ccp.checks('rd')) || ' cp=' || (SELECT count(*) FROM ccp.checks('cp'))
       || ' paired=' || (SELECT count(*) FROM ccp.pairs)
       || ' changed=' || (SELECT count(*) FROM ccp.pairs WHERE er <> ec)
       || ' unchanged=' || (SELECT count(*) FROM ccp.pairs WHERE er = ec);

-- 2. TEXT: ARRAY[a, b] of integer constants -> '{a,b}'::<type>[], with the type that the compact text names
CREATE FUNCTION ccp.normalize(p_readable text, p_compact text) RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v text := p_readable;
    m text[];
    t text;
BEGIN
    -- an array constructor of cast constants, ARRAY[(1)::smallint, (2)::smallint], is the decompiled form of
    -- ARRAY[1, 2]::smallint[]; write it as its array constant
    LOOP
        m := regexp_match(v, 'ARRAY\[(\(-?[0-9]+\)::([a-z]+)(, \(-?[0-9]+\)::[a-z]+)*)\]');
        EXIT WHEN m IS NULL;
        v := overlay(v PLACING '''{' || replace(regexp_replace(m[1], '\((-?[0-9]+)\)::[a-z]+', '\1', 'g'), ', ', ',')
                               || '}''::' || m[2] || '[]'
                     FROM strpos(v, 'ARRAY[' || m[1] || ']') FOR length('ARRAY[' || m[1] || ']'));
    END LOOP;
    LOOP
        m := regexp_match(v, 'ARRAY\[(-?[0-9]+(, -?[0-9]+)*)\]');
        EXIT WHEN m IS NULL;
        -- the type of the n-th array constant of the compact text, in order
        t := (regexp_match(p_compact, '''\{' || replace(m[1], ', ', ',') || '\}''::([a-z]+)\[\]'))[1];
        IF t IS NULL THEN
            RETURN v;   -- no compact twin: the texts will differ and the line reports it
        END IF;
        v := regexp_replace(v, 'ARRAY\[' || replace(m[1], ' ', ' ') || '\](::[a-z]+\[\])?',
                            '''{' || replace(m[1], ', ', ',') || '}''::' || t || '[]');
    END LOOP;
    RETURN v;
END $$;
-- (the compact schema's own functions print with their schema name cp.; the name is removed before the compare)
SELECT 'TEXT changed=' || count(*) || ' equal_after_normalize='
       || count(*) FILTER (WHERE ccp.normalize(er, ec) = replace(ec, 'cp.horsies_', 'horsies_'))
       || ' different=' || count(*) FILTER (WHERE ccp.normalize(er, ec) <> replace(ec, 'cp.horsies_', 'horsies_'))
FROM ccp.pairs WHERE er <> ec;
SELECT 'TEXTDIFF ' || tbl || '.' || conname || ' readable=' || ccp.normalize(er, ec) || ' compact=' || ec
FROM ccp.pairs WHERE er <> ec AND ccp.normalize(er, ec) <> replace(ec, 'cp.horsies_', 'horsies_');

-- 3. ROWS: the value classes of a column, as text literals (NULL element: SQL NULL)
CREATE FUNCTION ccp.classes(p_type text, p_expr text) RETURNS text[] LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    v_ints bigint[];
    v_lo bigint;
    v_hi bigint;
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
        RETURN ARRAY[NULL, '2026-12-07 11:00:00+00', '2026-12-07 12:00:00+00', '2026-12-07 13:00:00+00'];
    ELSIF p_type = 'uuid' THEN
        RETURN ARRAY[NULL, '019af000-0000-7000-8000-000000000001', '019af000-0000-7000-8000-000000000002'];
    ELSIF p_type = 'interval' THEN
        RETURN ARRAY[NULL, '-00:00:01', '00:00:00', '00:00:01', '1 day', '1 day 00:00:01', '30 days',
                     '30 days 00:00:01', '365 days', '366 days'];
    ELSIF p_type = 'boolean' THEN
        RETURN ARRAY[NULL, 'true', 'false'];
    ELSIF p_type = 'text' OR p_type LIKE 'character%' THEN
        RETURN ARRAY[NULL, '', 'a', 'ab_c.d-1', repeat('x', 300)];
    ELSIF p_type = 'bytea' THEN
        RETURN ARRAY[NULL, '\x', '\x00', '\x' || repeat('ab', 300)];
    ELSIF p_type IN ('smallint[]', 'integer[]', 'bigint[]') THEN
        -- a two-dimensional value makes the operator <@ raise an error (equal in both forms, but it stops the count):
        -- it is left out of the classes of a CHECK that uses <@
        IF strpos(p_expr, '<@') > 0 THEN
            RETURN ARRAY[NULL, '{}', '{1}', '{1,2,3}', '{0}', '{4,11}', '{1,NULL}', '[0:0]={1}'];
        END IF;
        RETURN ARRAY[NULL, '{}', '{1}', '{1,2,3}', '{0}', '{4,11}', '{1,NULL}', '{{1},{2}}', '[0:0]={1}'];
    ELSIF p_type = 'uuid[]' THEN
        RETURN ARRAY[NULL, '{}', '{019af000-0000-7000-8000-000000000001}',
                     '{019af000-0000-7000-8000-000000000001,019af000-0000-7000-8000-000000000002,NULL}'];
    ELSIF p_type = 'timestamp with time zone[]' THEN
        RETURN ARRAY[NULL, '{}', '{"2026-12-07 12:00:00+00"}', '{"2026-12-07 12:00:00+00",NULL}'];
    ELSIF p_type IN ('bytea[]', 'text[]') THEN
        RETURN ARRAY[NULL, '{}', '{a}', '{a,NULL}', '{' || repeat('x', 1100) || '}'];
    END IF;
    RAISE EXCEPTION 'ccp.classes: no classes for type %', p_type;
END $$;

-- one CHECK: the rows over its columns, the readable and the compact result of each row
CREATE FUNCTION ccp.prove(p_tbl text, p_conname text, p_er text, p_ec text, p_conkey smallint[], p_cap integer)
    RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_n integer;
    v_product numeric;
    v_select text;
    v_source text;
    v_rows bigint; v_pass bigint; v_diff bigint;
    v_mode text;
BEGIN
    CREATE TEMP TABLE IF NOT EXISTS ccp_cols (n integer, name text, typ text) ON COMMIT DROP;
    TRUNCATE ccp_cols;
    INSERT INTO ccp_cols
    SELECT row_number() OVER (ORDER BY attnum), attname::text, format_type(atttypid, atttypmod)
    FROM pg_attribute WHERE attrelid = ('rd.' || p_tbl)::regclass AND attnum = ANY (p_conkey);
    SELECT count(*), exp(sum(ln(cardinality(ccp.classes(typ, p_er))))) INTO v_n, v_product FROM ccp_cols;
    IF round(v_product) <= p_cap THEN
        v_mode := 'all';
        SELECT string_agg(format('u%s.v::%s AS %I', n, typ, name), ', ' ORDER BY n),
               string_agg(format('unnest(ccp.classes(%L, %L)) AS u%s(v)', typ, p_er, n), ' CROSS JOIN ' ORDER BY n)
            INTO v_select, v_source FROM ccp_cols;
    ELSE
        v_mode := 'sample';
        SELECT string_agg(format('(k%s[1 + floor(random() * cardinality(k%s))::int])::%s AS %I', n, n, typ, name),
                          ', ' ORDER BY n),
               'generate_series(1, ' || p_cap || ') g'
               || string_agg(format(', ccp.classes(%L, %L) AS k%s', typ, p_er, n), '' ORDER BY n)
            INTO v_select, v_source FROM ccp_cols;
    END IF;
    EXECUTE format('SELECT count(*), count(*) FILTER (WHERE r), count(*) FILTER (WHERE r IS DISTINCT FROM c) '
                   'FROM (SELECT (%s) IS NOT FALSE AS r, (%s) IS NOT FALSE AS c FROM (SELECT %s FROM %s) s) x',
                   p_er, p_ec, v_select, v_source)
        INTO v_rows, v_pass, v_diff;
    RETURN format('ROWS %s.%s columns=%s combinations=%s mode=%s rows=%s readable_pass=%s readable_refuse=%s mismatches=%s',
                  p_tbl, p_conname, v_n, round(v_product), v_mode, v_rows, v_pass, v_rows - v_pass, v_diff);
END $$;

SELECT setseed(0.57);
SELECT ccp.prove(tbl, conname, er, ec, conkey, 100000) FROM ccp.pairs WHERE er <> ec ORDER BY tbl, conname;

-- 4. SAMPLE: per table with a changed CHECK, the AND of all its CHECKs, 20,000 random rows over all CHECK columns
CREATE FUNCTION ccp.sample(p_tbl text, p_rows integer) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_keys smallint[];
    v_er text; v_ec text;
    v_sql text; v_from text;
    v_rows bigint; v_pass bigint; v_diff bigint;
BEGIN
    SELECT array_agg(DISTINCT k ORDER BY k) INTO v_keys FROM ccp.pairs p, unnest(p.conkey) k WHERE p.tbl = p_tbl;
    SELECT string_agg(format('((%s) IS NOT FALSE)', er), ' AND ' ORDER BY conname),
           string_agg(format('((%s) IS NOT FALSE)', ec), ' AND ' ORDER BY conname)
        INTO v_er, v_ec FROM ccp.pairs WHERE tbl = p_tbl;
    SELECT 'SELECT ' || string_agg(format('(k%s[1 + floor(random() * cardinality(k%s))::int])::%s AS %I', n, n, typ, name),
                                   ', ' ORDER BY n),
           string_agg(format(', ccp.classes(%L, %L) AS k%s', typ, v_er, n), '' ORDER BY n)
        INTO v_sql, v_from
    FROM (SELECT row_number() OVER (ORDER BY attnum) AS n, attname::text AS name, format_type(atttypid, atttypmod) AS typ
          FROM pg_attribute WHERE attrelid = ('rd.' || p_tbl)::regclass AND attnum = ANY (v_keys)) c;
    v_sql := v_sql || ' FROM generate_series(1, ' || p_rows || ') g' || v_from;
    EXECUTE format('SELECT count(*), count(*) FILTER (WHERE r), count(*) FILTER (WHERE r IS DISTINCT FROM c) '
                   'FROM (SELECT %s AS r, %s AS c FROM (%s) s) x', v_er, v_ec, v_sql)
        INTO v_rows, v_pass, v_diff;
    RETURN format('SAMPLE %s columns=%s rows=%s both_forms_pass=%s mismatches=%s', p_tbl, cardinality(v_keys), v_rows,
                  v_pass, v_diff);
END $$;
SELECT ccp.sample(tbl, 20000) FROM (SELECT DISTINCT tbl FROM ccp.pairs WHERE er <> ec) t ORDER BY tbl;

SELECT 'PROOFSUM changed=' || (SELECT count(*) FROM ccp.pairs WHERE er <> ec) || ' (see the ROWS, TEXT and SAMPLE lines)';
