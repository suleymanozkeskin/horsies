# Contributing

## Task terminalization boundary

A transition of `horsies_tasks.status` to `COMPLETED`, `FAILED`, `CANCELLED`,
or `EXPIRED` must use the lifecycle boundary of the core:

1. Define or extend an exhaustive command in
   `core/src/core/lifecycle/commands.rs` (`TerminalizationCommand`).
2. Execute it through `core/src/broker/terminalization.rs`.
3. Define the database mutation only in the baseline SQL functions
   (`core/baseline/`).
4. Return a typed outcome (`TerminalizationOutcome`,
   `core/src/core/lifecycle/outcomes.rs`). Expected race outcomes are data,
   not exceptions or row-count interpretation.
5. Add the operation to the lifecycle matrix and exercise its applied,
   replay, refusal, lost-claim, and absence cases as applicable.

Do not add a direct terminal-status update to a broker, worker, monitoring,
workflow, or model module. Callers own transaction composition for attempt and
workflow-node writes; terminalization functions never commit.

`core/tests/writer_inventory.rs` enforces the database-program boundary.
`core/src/broker/terminalization_matrix.rs` executes the transition matrix
against PostgreSQL, and
`core/src/broker/lifecycle_tests/terminal_writer_characterization.rs` names,
for each terminalization kind, one test where its writer applies and one
where it refuses. `clients/python/tests/lifecycle_matrix.py` declares the
sixteen terminal writer contracts, and
`clients/python/tests/unit/test_lifecycle_matrix.py` checks the declaration
against the baseline SQL functions.

## Test database configuration

Every database-backed test suite (Rust core, Rust client, Python, and
TypeScript) reads its disposable PostgreSQL server URL exclusively from
process environment variables — **no file source (`.env`, `.env.test`) is ever
loaded**. Set `HORSIES_TEST_DATABASE_URL`; suites fail closed when it is unset
or blank and never fall back to `DATABASE_URL`, `.env`, `.env.test`,
`DB_PASSWORD`, `HORSES_E2E_DB_URL`, `HORSIES_TEST_DATABASE_URL_DIRECT`, or
`localhost:5432`.

Because the suites connect to the `postgres` maintenance database and create
and drop temporary `<prefix>*` databases (prefix configured via
`HORSIES_TEST_DATABASE_PREFIX`, default `horsies_test_`), only point
`HORSIES_TEST_DATABASE_URL` at a disposable PostgreSQL server.

PgBouncer lanes use the same direct URL (`HORSIES_TEST_DATABASE_URL`) plus
`HORSIES_TEST_DATABASE_URL_TRANSACTION` (and, for pool-mode contract tests,
`HORSIES_TEST_DATABASE_URL_PREPARED`, `HORSIES_TEST_DATABASE_URL_SESSION`, and
`HORSIES_TEST_DATABASE_URL_STATEMENT`). Python PgBouncer tests also require
`HORSIES_PGBOUNCER_TEST=1` (omitting it skips all Python PgBouncer tests).
