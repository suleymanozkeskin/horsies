# PgBouncer Test Stack

This stack is only for Perennial contract tests. It intentionally uses a static
`userlist.txt` with plain local test credentials; managed providers may use a
different authentication path. Authentication is not part of the contract under
test here.

Images are pinned by digest and forced to `linux/amd64` so CI cannot drift when
upstream tags move. The fixture intentionally targets Postgres 18 and PgBouncer
v1.24.1-p1, while keeping provider-specific details out of the contract.
Host ports are intentionally high (`15432`, `16432`, `16433`, `16434`, `16435`, `16436`)
to avoid colliding with developer machines that already run Postgres or
PgBouncer. The `16435` transaction-pool service has `default_pool_size = 1` and
exists only for the prepared-statement collision control test. The `16436`
transaction-pool service has the `connect_query` that
`website/src/content/docs/troubleshooting/pgbouncer.md` gives for the entry of Perennial.

The core tests that need this stack are ignored unless the cargo feature
`pgbouncer-fixture-tests` is on (`core/Cargo.toml`). Run the commands from the
repository root:

```bash
docker compose -f clients/python/tests/fixtures/pgbouncer/compose.yaml up -d --wait

PERENNIAL_TEST_DATABASE_URL=postgresql://postgres:testpassword@localhost:15432/perennial \
PERENNIAL_TEST_DATABASE_URL_TRANSACTION=postgresql://postgres:testpassword@localhost:16432/perennial \
PERENNIAL_TEST_DATABASE_URL_SESSION=postgresql://postgres:testpassword@localhost:16433/perennial \
PERENNIAL_TEST_DATABASE_URL_STATEMENT=postgresql://postgres:testpassword@localhost:16434/perennial \
PERENNIAL_TEST_DATABASE_URL_CONNECT_QUERY=postgresql://postgres:testpassword@localhost:16436/perennial \
cargo test -p perennial-core-store --features pgbouncer-fixture-tests --lib -- \
  broker::pgbouncer_contract_tests:: \
  broker::claims::tests::claims_under_dead_rows::behind_a_pooler
cargo test -p perennial-core --features pgbouncer-fixture-tests --test core_integration -- db_statement_layer::

docker compose -f clients/python/tests/fixtures/pgbouncer/compose.yaml down -v
```

The `.github/workflows/tests-full.yml` job `rust-pgbouncer` runs the same commands.
