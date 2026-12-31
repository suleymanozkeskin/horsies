# Contributing

## The end of a task run

One SQL function writes the end of a task run: `perennial_end_task_run_batch` in
`core/store/baseline/0004_task_functions.sql`. It inserts the row of
`perennial_task_run_ends`, and for an attempt that is retried the row of
`perennial_task_run_superseded_attempts`.

1. Call it through `core/store/src/broker/terminalization.rs`. Put a change of what
   ends a run into the function, not into a statement beside it.
2. Return a typed outcome for each item (`EndTaskRunItemOutcome`). An expected
   race, for example a lost claim, is an outcome and not an error.
3. Write the row of `perennial_feed_pending` in the same SQL statement as the
   end.

`core/tests/writer_inventory.rs` enforces the rules: it refuses a second writer
of the two tables in the baseline SQL and in `core/src/`, and it checks the
functions of an installed database.

## Test database configuration

Every database-backed test suite (Rust core, Rust client, Python, and
TypeScript) reads its disposable PostgreSQL server URL exclusively from
process environment variables — **no file source (`.env`, `.env.test`) is ever
loaded**. Set `PERENNIAL_TEST_DATABASE_URL`; suites fail closed when it is unset
or blank and never fall back to `DATABASE_URL`, `.env`, `.env.test`,
`DB_PASSWORD`, `HORSES_E2E_DB_URL`, `PERENNIAL_TEST_DATABASE_URL_DIRECT`, or
`localhost:5432`.

Because the suites connect to the `postgres` maintenance database and create
and drop temporary `<prefix>*` databases (prefix configured via
`PERENNIAL_TEST_DATABASE_PREFIX`, default `perennial_test_`), only point
`PERENNIAL_TEST_DATABASE_URL` at a disposable PostgreSQL server.

PgBouncer lanes use the same direct URL (`PERENNIAL_TEST_DATABASE_URL`) plus
`PERENNIAL_TEST_DATABASE_URL_TRANSACTION` (and, for pool-mode contract tests,
`PERENNIAL_TEST_DATABASE_URL_PREPARED`, `PERENNIAL_TEST_DATABASE_URL_SESSION`,
`PERENNIAL_TEST_DATABASE_URL_STATEMENT`, and
`PERENNIAL_TEST_DATABASE_URL_CONNECT_QUERY`). Python PgBouncer tests also require
`PERENNIAL_PGBOUNCER_TEST=1` (omitting it skips all Python PgBouncer tests).
