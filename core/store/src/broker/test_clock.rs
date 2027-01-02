//! The install of the clock of a test database.
//!
//! A production database never runs this text. The test runtime runs it in a
//! schema that it marks as a test schema, and the tests of the core run it in
//! their own databases.

/// Replaces `perennial_now()` and `perennial_clock_timestamp()` with the server
/// clock plus a forward offset, which `perennial_test_clock_advance(interval)`
/// moves. An advance is time that passed, so the clock of retention counts it: the lock
/// keeps a pass out that has read the offset of before. A test of a
/// step of the server clock moves `offset_by` alone. Install it before the first statement that reads the clock.
pub const INSTALL_TEST_CLOCK_SQL: &str = "\
CREATE TABLE perennial.perennial_test_clock ( \
    only_row boolean NOT NULL, \
    offset_by interval NOT NULL, \
    CONSTRAINT perennial_test_clock_pkey PRIMARY KEY (only_row), \
    CONSTRAINT perennial_test_clock_one_row CHECK (only_row), \
    CONSTRAINT perennial_test_clock_forward CHECK (offset_by >= interval '0') \
); \
INSERT INTO perennial.perennial_test_clock (only_row, offset_by) VALUES (true, interval '0'); \
CREATE OR REPLACE FUNCTION perennial.perennial_now() RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE \
    AS 'SELECT pg_catalog.now() + (SELECT offset_by FROM perennial.perennial_test_clock)'; \
CREATE OR REPLACE FUNCTION perennial.perennial_clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE PARALLEL SAFE \
    AS 'SELECT pg_catalog.clock_timestamp() + (SELECT offset_by FROM perennial.perennial_test_clock)'; \
CREATE FUNCTION perennial.perennial_test_clock_advance(p_by interval) RETURNS timestamptz LANGUAGE sql \
    SET search_path = perennial, pg_temp AS $$ \
    LOCK TABLE perennial.perennial_retention_clock IN SHARE ROW EXCLUSIVE MODE; \
    UPDATE perennial.perennial_retention_clock SET seen_at = seen_at + p_by; \
    UPDATE perennial.perennial_test_clock SET offset_by = offset_by + p_by WHERE only_row RETURNING pg_catalog.now() + offset_by \
$$;";
