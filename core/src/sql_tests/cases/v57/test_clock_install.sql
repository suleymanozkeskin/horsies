-- The test runtime's clock. Run on a TEST database only, after
-- the runtime refuses a database whose schema version row says production. It replaces the two
-- production bodies with the real time plus the offset of one row; an advance only raises the offset (the CHECK).
-- The test bodies have a sub-select, so the planner does not inline them; a STABLE function still makes an index
-- condition.
CREATE TABLE perennial_test_clock (
    only_row boolean NOT NULL,
    offset_by interval NOT NULL,
    CONSTRAINT perennial_test_clock_pkey PRIMARY KEY (only_row),
    CONSTRAINT perennial_test_clock_one_row CHECK (only_row),
    CONSTRAINT perennial_test_clock_forward CHECK (offset_by >= interval '0')
);
INSERT INTO perennial_test_clock (only_row, offset_by) VALUES (true, interval '0');
CREATE OR REPLACE FUNCTION perennial_now() RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE
    AS 'SELECT now() + (SELECT offset_by FROM perennial_test_clock)';
CREATE OR REPLACE FUNCTION perennial_clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE PARALLEL SAFE
    AS 'SELECT clock_timestamp() + (SELECT offset_by FROM perennial_test_clock)';
-- advance (the runtime's clock.advance(duration)): never lowers the offset
CREATE FUNCTION perennial_test_clock_advance(p_by interval) RETURNS timestamptz LANGUAGE sql AS $$
    LOCK TABLE perennial_retention_clock IN SHARE ROW EXCLUSIVE MODE;
    UPDATE perennial_retention_clock SET seen_at = seen_at + p_by;
    UPDATE perennial_test_clock SET offset_by = offset_by + p_by WHERE only_row RETURNING now() + offset_by
$$;
