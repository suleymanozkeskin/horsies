-- The installation id of the baseline on a fresh install: the one row and its constraints, and each answer of
-- perennial_reset_installation. Single-session cases only; the two-session case (two resets of one id) is in
-- sql_tests/installation_sql.rs. The caller runs the script in one transaction and rolls it back.
--
-- Every check calls inst_expect or inst_expect_sqlstate, which raise on a mismatch with the case label.

CREATE FUNCTION inst_expect(p_label text, p_actual text, p_expected text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF p_actual IS DISTINCT FROM p_expected THEN
        RAISE EXCEPTION 'case %: expected %, got %', p_label, p_expected, p_actual;
    END IF;
END
$$;

-- Runs one statement and checks that it fails with the given SQLSTATE. The block rolls back what it wrote.
CREATE FUNCTION inst_expect_sqlstate(p_label text, p_statement text, p_sqlstate text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    BEGIN
        EXECUTE p_statement;
    EXCEPTION WHEN OTHERS THEN
        IF SQLSTATE <> p_sqlstate THEN
            RAISE EXCEPTION 'case %: expected SQLSTATE %, got % (%)', p_label, p_sqlstate, SQLSTATE, SQLERRM;
        END IF;
        RETURN;
    END;
    RAISE EXCEPTION 'case %: expected SQLSTATE %, the statement succeeded', p_label, p_sqlstate;
END
$$;

-- The stored id, or '-' when the table holds no row.
CREATE FUNCTION inst_stored() RETURNS text LANGUAGE sql AS $$
    SELECT COALESCE((SELECT installation_id::text FROM perennial_installation), '-')
$$;

-- One reset of p_current: the outcome, and whether the returned id is the stored id after the call ('stored'), NULL
-- ('null'), or another id ('other').
CREATE FUNCTION inst_reset(p_current uuid) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', r.outcome,
        CASE
            WHEN r.installation_id IS NULL THEN 'null'
            WHEN r.installation_id::text = inst_stored() THEN 'stored'
            ELSE 'other'
        END)
    FROM perennial_reset_installation(p_current) r
$$;

CREATE TEMPORARY TABLE inst_seen (label text PRIMARY KEY, installation_id uuid NOT NULL, recorded_at timestamptz NOT NULL);
INSERT INTO inst_seen SELECT 'install', installation_id, recorded_at FROM perennial_installation;

------------------------------------------------------------------------------------------------------------------------
-- The row that the migration writes
------------------------------------------------------------------------------------------------------------------------

SELECT inst_expect('row: the migration writes one row',
    (SELECT count(*) FROM perennial_installation)::text, '1');
SELECT inst_expect('row: the id is a random (version 4) UUID',
    (SELECT substr(installation_id::text, 15, 1) FROM perennial_installation), '4');
SELECT inst_expect('row: only_row is true',
    (SELECT only_row FROM perennial_installation)::text, 'true');
SELECT inst_expect('row: recorded_at is not in the future',
    (SELECT recorded_at <= statement_timestamp() FROM perennial_installation)::text, 'true');
SELECT inst_expect_sqlstate('row: a second row of only_row true is a duplicate key',
    'INSERT INTO perennial_installation VALUES (true, gen_random_uuid(), now())', '23505');
SELECT inst_expect_sqlstate('row: only_row false breaks the CHECK',
    'INSERT INTO perennial_installation VALUES (false, gen_random_uuid(), now())', '23514');
SELECT inst_expect_sqlstate('row: the id is NOT NULL',
    'UPDATE perennial_installation SET installation_id = NULL', '23502');
SELECT inst_expect_sqlstate('row: recorded_at is NOT NULL',
    'UPDATE perennial_installation SET recorded_at = NULL', '23502');

------------------------------------------------------------------------------------------------------------------------
-- perennial_reset_installation
------------------------------------------------------------------------------------------------------------------------

SELECT inst_expect('reset: another id answers CURRENT_DIFFERS with the stored id',
    inst_reset('00000000-0000-0000-0000-000000000001'), 'CURRENT_DIFFERS:stored');
SELECT inst_expect('reset: NULL answers CURRENT_DIFFERS with the stored id',
    inst_reset(NULL), 'CURRENT_DIFFERS:stored');
SELECT inst_expect('reset: CURRENT_DIFFERS writes nothing',
    inst_stored(), (SELECT installation_id::text FROM inst_seen WHERE label = 'install'));
SELECT inst_expect('reset: CURRENT_DIFFERS keeps recorded_at',
    (SELECT recorded_at FROM perennial_installation)::text,
    (SELECT recorded_at FROM inst_seen WHERE label = 'install')::text);

SELECT inst_expect('reset: the stored id answers RESET with the new stored id',
    inst_reset((SELECT installation_id FROM inst_seen WHERE label = 'install')), 'RESET:stored');
SELECT inst_expect('reset: RESET writes another id',
    (inst_stored() <> (SELECT installation_id::text FROM inst_seen WHERE label = 'install'))::text, 'true');
SELECT inst_expect('reset: the new id is a random (version 4) UUID',
    substr(inst_stored(), 15, 1), '4');
SELECT inst_expect('reset: RESET writes a later recorded_at than the install',
    (SELECT recorded_at > (SELECT recorded_at FROM inst_seen WHERE label = 'install')
     FROM perennial_installation)::text, 'true');
SELECT inst_expect('reset: the table still holds one row',
    (SELECT count(*) FROM perennial_installation)::text, '1');
INSERT INTO inst_seen SELECT 'reset', installation_id, recorded_at FROM perennial_installation;

SELECT inst_expect('reset: a repeat of the same id answers CURRENT_DIFFERS with the new id',
    inst_reset((SELECT installation_id FROM inst_seen WHERE label = 'install')), 'CURRENT_DIFFERS:stored');
SELECT inst_expect('reset: the repeat writes nothing',
    inst_stored(), (SELECT installation_id::text FROM inst_seen WHERE label = 'reset'));

DELETE FROM perennial_installation;
SELECT inst_expect('reset: a table with no row answers NOT_RECORDED with no id',
    inst_reset((SELECT installation_id FROM inst_seen WHERE label = 'reset')), 'NOT_RECORDED:null');
SELECT inst_expect('reset: NOT_RECORDED writes no row',
    (SELECT count(*) FROM perennial_installation)::text, '0');
