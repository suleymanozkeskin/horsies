-- The helpers that the CHECK proofs share (compact_checks_proof.sql, row_rules_proof.sql): the stored CHECKs of a
-- schema, and the value classes of a column.
CREATE SCHEMA check_proof;

-- the CHECKs of the tables of a schema that are not partitions: the stored expression of each (pg_get_expr) and the
-- columns that it reads
CREATE FUNCTION check_proof.checks(p_schema text) RETURNS TABLE (tbl text, conname text, expr text, conkey smallint[])
    LANGUAGE sql STABLE AS $$
    SELECT c.relname::text, k.conname::text, pg_get_expr(k.conbin, k.conrelid), k.conkey
    FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = p_schema AND k.contype = 'c' AND c.relkind IN ('r', 'p') AND NOT c.relispartition $$;

-- The value classes of a column of the type p_type for the CHECK text p_expr, as text literals (NULL element: SQL
-- NULL). NULL, and by type: an integer column every integer constant of the text, one below and one above it, and 0;
-- a time column three times an hour apart; a uuid column two ids; an interval column bounds around 0, 1 day, 30 and
-- 365 days; an array column NULL, empty, one and three elements, a NULL element and two dimensions; a text or bytea
-- column short, empty and long values.
CREATE FUNCTION check_proof.classes(p_type text, p_expr text) RETURNS text[] LANGUAGE plpgsql IMMUTABLE AS $$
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
    RAISE EXCEPTION 'check_proof.classes: no classes for type %', p_type;
END $$;
