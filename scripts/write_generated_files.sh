#!/usr/bin/env bash
# Runs every program that writes a generated file of the repository, in the order in which they read each other's output.
#
#   PERENNIAL_TEST_DATABASE_URL=postgresql://... scripts/write_generated_files.sh
#
# After it, `git diff` shows the generated files that were stale. A tree whose files are current stays as it is. The job
# write-generated-files of .github/workflows/tests.yml runs it on a branch and gives the difference as a patch.
#
# Needs: the Rust toolchain with rustfmt, uv, bun, and a PostgreSQL server where it may create databases. It builds the
# native module of the Python client and installs the packages of webui/ and of clients/python.
# Exit status: nonzero at the first program that fails. The files that were written before it stay.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
: "${PERENNIAL_TEST_DATABASE_URL:?the URL of a test server}"

part() { # <what is written> <command> [arguments]
  local what="$1" began=$SECONDS output status=0
  shift
  output="$(mktemp)"
  "$@" >"$output" 2>&1 || status=$?
  if [ "$status" -ne 0 ]; then
    cat "$output"
    echo "::error::$what: its program ended with $status: $*"
    exit "$status"
  fi
  rm -f "$output"
  echo "$((SECONDS - began)) s  $what"
}
# For a file that a test writes. A filter that finds no test is an error: cargo ends with 0 for it and writes nothing.
part_of_a_test() { # <what is written> <cargo test command>
  local what="$1"
  shift
  part "$what" ran_a_test "$@"
}
ran_a_test() { # <cargo test command>
  local output status=0
  output="$("$@" 2>&1)" || status=$?
  printf '%s\n' "$output"
  [ "$status" -eq 0 ] || return "$status"
  grep -qE '^test result: ok\. [1-9][0-9]* passed' <<<"$output" || { echo "no test ran"; return 1; }
}
in_folder() { (cd "$1" && shift && "$@"); }
into_file() { # <file> <command> [arguments]
  local file="$1" draft
  shift
  draft="$(mktemp)"
  "$@" >"$draft" && cat "$draft" >"$file" && rm -f "$draft"
}
# One selection of crates and features for all tests that write, so they are built once.
CORE_TESTS=(cargo test --locked -p perennial-core -p perennial-engine --features "perennial-engine/tokio-postgres,perennial-engine/sqlx,perennial-core/web,perennial-core/metrics-endpoint")
PYTHON="$PWD/clients/python/.venv/bin/python"

# The model gives the code sets, the stubs of the specification and what the clients take from them.
part "the code sets and the defaults of the model" python3 -I spec/tools/gen_code_sets.py
for script in rust/tools/gen_code_sets rust/tools/gen_blocking typescript/gen_code_sets; do
  part "the specification: $script" python3 -I "spec/$script.py"
done
part "the blocking stubs of the specification" python3 -I spec/tools/gen_blocking.py
part "the capability table" python3 -I spec/tools/gen_capability_table.py
part "the code sets in the fixtures of the core" scripts/sync_model_code_sets.sh
part "the reason catalogs of the TypeScript generator" scripts/sync_model_reason_catalogs.sh
part "the ceiling of a stored value in the texts" python3 scripts/stored_value_ceiling.py
part "the row rules" python3 tools/row-rules/generate.py --schema core/store/baseline/0001_schema.sql --out core/store/baseline/0002_row_rules.sql
for script in gen_code_sets gen_mirror gen_blocking; do
  part "the Rust client: $script" in_folder clients/rust python3 -I "scripts/$script.py"
done
for script in gen_outcome_types gen_app_calls gen_context_calls gen_init; do
  part "the Python client: $script" python3 "clients/python/tools/$script.py" spec/python/perennial clients/python/perennial
done
part "the texts of the Python client" python3 clients/python/tools/doc_texts.py --write

# The core gives the catalogs and its recorded answers.
part "(build)" "${CORE_TESTS[@]}" --lib --test core_integration --no-run
part "the catalogs of the Python client" cargo run --locked -p perennial-codegen -- write clients/python/perennial
part "the catalogs of the TypeScript client" cargo run --locked -p perennial-typescript-codegen -- write clients/typescript/perennial
part_of_a_test "the wire answers and the refusals" "${CORE_TESTS[@]}" --lib -- --ignored write_the_fixtures_of_the_wire_answers
part_of_a_test "the event fixtures" cargo test --locked -p perennial-core-model --lib -- --ignored write_the_event_fixtures_of_the_contract_version
part_of_a_test "the contract of the web pages" env PERENNIAL_UPDATE_PAGE_CONTRACT=1 "${CORE_TESTS[@]}" --lib -- web::page_contract_tests::the_page_holds
part_of_a_test "the public surface of the core" env PERENNIAL_UPDATE_PUBLIC_SURFACE=1 "${CORE_TESTS[@]}" --test core_integration -- public_surface::
part_of_a_test "the snapshot of the metric catalog" env PERENNIAL_UPDATE_METRIC_CATALOG=1 cargo test --locked -p perennial-core-telemetry --lib -- telemetry::catalog::tests::the_catalog_is_its_snapshot
part "the inventory of the numeric constants" into_file crossclient/bounds_core_inventory.tsv python3 -I crossclient/list_rust_constants.py

contract_database="perennial_contract_$$"
contract_url="$(python3 -I -c 'import sys, urllib.parse as u; p = u.urlsplit(sys.argv[1]); print(u.urlunsplit(p._replace(path="/" + sys.argv[2])))' "$PERENNIAL_TEST_DATABASE_URL" "$contract_database")"
part "(a database for the contract)" psql "$PERENNIAL_TEST_DATABASE_URL" -v ON_ERROR_STOP=1 -qc "CREATE DATABASE $contract_database"
trap 'psql "$PERENNIAL_TEST_DATABASE_URL" -qc "DROP DATABASE IF EXISTS $contract_database"' EXIT
part "the contract snapshot" env PERENNIAL_CONTRACT_DATABASE_URL="$contract_url" cargo run --locked -q -p perennial-contract-check --bin perennial-contract-snapshot -- generate --output core/contract/contract.snapshot

part "(the packages of the web UI)" in_folder webui bun install --frozen-lockfile
part "the build of the web UI" in_folder webui bun run build

# The build texts are digests of the clients. The native module holds one, so it is built after them.
part "the build texts of the clients" python3 -I scripts/gen_build_text.py
part "(the packages of the Python client)" in_folder clients/python uv sync --frozen --no-install-project
part "(the native module of the Python client)" in_folder clients/python env VIRTUAL_ENV="$PWD/clients/python/.venv" uvx --python 3.13 --from maturin==1.16.0 maturin develop
part "the outcomes of the wire answers" in_folder clients/python "$PYTHON" -m tests.wire_answer_outcomes
part "the blocking workflows of the generated tests" in_folder clients/python "$PYTHON" -m tests.e2e.generated.make_blocking

part "the errors page of the Python client" "$PYTHON" website/scripts/errors_reference.py --write
part "the errors page of the TypeScript client" python3 -I website/scripts/errors_reference_typescript.py --write
for page in changelog metric-reference outbox-ddl; do
  part "the page $page" in_folder website bun "scripts/$page.mjs"
done
# The page index reads the title and the summary of every page, the generated pages above too.
part "the page index llms.txt" in_folder website bun scripts/llms-txt.mjs
echo "every program ran"
