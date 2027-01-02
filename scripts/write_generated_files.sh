#!/usr/bin/env bash
# Runs every program that writes a generated file of the repository, in the order in which they read each other's output.
#
#   PERENNIAL_TEST_DATABASE_URL=postgresql://... scripts/write_generated_files.sh [--changed <file> [--inner <file>]]
#   scripts/write_generated_files.sh --list
#
# --changed  only the parts that a change needs. <file> has one path in each line: the files that differ from a tree
#            whose generated files are current. scripts/generated_files.toml says what each part reads. A part that is left
#            out is named with its cause. Without this option every part runs; a release needs that.
# --inner    beside --changed: <file> has those of the changed paths in which nothing changed that another crate can see. A part
#            with `inner_changes_of` in scripts/repository_graph.toml starts for them only in the crates that it names there.
# --list     the name of each part, in their order. It runs nothing.
#
# After it, `git diff` shows the generated files that were stale. A tree whose files are current stays as it is. The job
# write-generated-files of .github/workflows/tests.yml runs it on a branch and gives the difference as a patch.
#
# Needs: the Rust toolchain with rustfmt, cargo-about (its version: scripts/third_party_licences.py), uv, bun, and a PostgreSQL server where it may create databases. It builds the
# native module of the Python client and installs the packages of webui/ and of clients/python.
# Exit status: nonzero at the first program that fails. The files that were written before it stay.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
changed="" inner="" list=no state=""
case "${1:-}" in
  "") ;;
  --changed)
    changed="${2:?the file with the changed paths}"
    case "${3:-}" in
      "") ;;
      --inner) inner="${4:?the file with the paths of the inner changes}" ;;
      *) echo "write_generated_files.sh: $3 is no option beside --changed" >&2; exit 2 ;;
    esac
    ;;
  --list) list=yes ;;
  *) sed -n '2,18p' "$0" >&2; exit 2 ;;
esac
clean_up() {
  [ -z "$state" ] || rm -r "$state"
  [ -z "${contract_database:-}" ] || psql "$PERENNIAL_TEST_DATABASE_URL" -qc "DROP DATABASE IF EXISTS $contract_database"
}
trap clean_up EXIT
if [ "$list" = no ]; then
  : "${PERENNIAL_TEST_DATABASE_URL:?the URL of a test server}"
  state="$(mktemp -d)"
  python3 -I scripts/generated_files_map.py begin "$state" ${changed:+"$changed"} ${inner:+"$inner"}
fi

# One written thing. `--after <preparation>` names what must be there first: the function prepare_<preparation> makes it,
# once, and only when a part that needs it runs.
part() { # [--after <preparation>] <what is written> <command> [arguments]
  local after="" what verdict
  if [ "$1" = --after ]; then after="$2"; shift 2; fi
  what="$1"
  if [ "$list" = yes ]; then echo "$what"; return 0; fi
  if [ -n "$changed" ]; then
    verdict="$(python3 -I scripts/generated_files_map.py asks "$state" "$what")"
    case "$verdict" in
      run\ *) ;;
      *) echo "left out  $what: ${verdict#skip }"; return 0 ;;
    esac
  fi
  [ -z "$after" ] || prepared "$after"
  timed "$@"
  python3 -I scripts/generated_files_map.py ran "$state" "$what"
}
made=" "
prepared() { # <preparation>
  case "$made" in *" $1 "*) return 0 ;; esac
  "prepare_$1"
  made="$made$1 "
}
timed() { # <what is done> <command> [arguments]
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
  part --after core "$what" ran_a_test "$@"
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
# One compile of the core for every program that contains it. The programs then have features that no release has: the test
# features too. Nothing of this build is shipped. It writes files, which are the same as from a build of each program alone.
. scripts/one_core_build.sh
CORE_TESTS=(cargo test "${CORE[@]}")
BUILT="${CARGO_TARGET_DIR:-$PWD/target}/debug"
prepare_core() {
  timed "(the tests of the core)" "${CORE_TESTS[@]}" --lib --test core_integration --no-run
  # The integration test is in this command for its features alone: it takes the test features of the core along.
  timed "(the programs with the core in them)" cargo build "${CORE[@]}" --bins --test core_integration
}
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
part "the Rust skill names table" python3 -I clients/rust/scripts/gen_skill_table.py
for script in gen_outcome_types gen_app_calls gen_context_calls gen_init; do
  part "the Python client: $script" python3 "clients/python/tools/$script.py" spec/python/perennial clients/python/perennial
done
part "the texts of the Python client" python3 clients/python/tools/doc_texts.py --write

# The core gives the catalogs and its recorded answers.
part --after core "the catalogs of the Python client" "$BUILT/perennial-codegen" write clients/python/perennial
part --after core "the catalogs of the TypeScript client" "$BUILT/perennial-typescript-codegen" write clients/typescript/perennial
part_of_a_test "the wire answers and the refusals" "${CORE_TESTS[@]}" --lib -- --ignored write_the_fixtures_of_the_wire_answers
# The next two are tests of a crate low in the core, so each builds that crate and not the whole core.
part "the event fixtures" ran_a_test cargo test --locked -p perennial-core-model --lib -- --ignored write_the_event_fixtures_of_the_contract_version
part_of_a_test "the contract of the web pages" env PERENNIAL_UPDATE_PAGE_CONTRACT=1 "${CORE_TESTS[@]}" --lib -- web::page_contract_tests::the_page_holds
# It reads the source text, and its program holds no crate of the core.
part "the public surface of the core" ran_a_test env PERENNIAL_UPDATE_PUBLIC_SURFACE=1 cargo test --locked -p perennial-core-source-scans --test source_scans -- public_surface::
part "the snapshot of the metric catalog" ran_a_test env PERENNIAL_UPDATE_METRIC_CATALOG=1 cargo test --locked -p perennial-core-telemetry --features metrics-endpoint --lib -- telemetry::catalog::tests::the_catalog_is_its_snapshot
part "the inventory of the numeric constants" into_file crossclient/bounds_core_inventory.tsv python3 -I crossclient/list_rust_constants.py

prepare_contract_database() {
  prepared core
  contract_database="perennial_contract_$$"
  contract_url="$(python3 -I -c 'import sys, urllib.parse as u; p = u.urlsplit(sys.argv[1]); print(u.urlunsplit(p._replace(path="/" + sys.argv[2])))' "$PERENNIAL_TEST_DATABASE_URL" "$contract_database")"
  timed "(a database for the contract)" psql "$PERENNIAL_TEST_DATABASE_URL" -v ON_ERROR_STOP=1 -qc "CREATE DATABASE $contract_database"
}
write_the_contract() { PERENNIAL_CONTRACT_DATABASE_URL="$contract_url" "$BUILT/perennial-contract-snapshot" generate --output core/contract/contract.snapshot; }
part --after contract_database "the contract snapshot" write_the_contract

prepare_web_packages() { timed "(the packages of the web UI)" in_folder webui bun install --frozen-lockfile; }
part --after web_packages "the build of the web UI" in_folder webui bun run build
# After the build of the web UI: each notice ends with the notice of that build.
part "the licences of third-party code" python3 -I scripts/third_party_licences.py

# The build texts are digests of the clients. The native module holds one, so it is built after them.
part "the build texts of the clients" python3 -I scripts/gen_build_text.py
# The Python package of this checkout, with a native module. It only serves the program below, and nobody tests or ships it. When a part
# has compiled the core before, the module takes that core, with its test features. Else it compiles alone, without the tests of the core.
prepare_python_package() {
  timed "(the packages of the Python client)" in_folder clients/python uv sync --frozen --no-install-project
  case "$made" in
    *" core "*) timed "(the native module of the Python client)" cargo build "${CORE[@]}" -p perennial-python \
      --features perennial-python/extension-module --lib --test core_integration ;;
    *) timed "(the native module of the Python client, alone)" cargo build --locked -p perennial-python --features extension-module --lib ;;
  esac
  cp "$BUILT/lib_core.so" clients/python/perennial/_core.abi3.so
}
in_the_python_client() { (cd clients/python && PYTHONPATH="$PWD" "$PYTHON" "$@"); }
part --after python_package "the outcomes of the wire answers" in_the_python_client -m tests.wire_answer_outcomes
part "the blocking workflows of the generated tests" python3 -I clients/python/tests/e2e/generated/make_blocking.py

part "the errors page of the Python client" uv run -q --no-project --python 3.13 --with pydantic python website/scripts/errors_reference_alone.py --write
part "the errors page of the TypeScript client" python3 -I website/scripts/errors_reference_typescript.py --write
for page in changelog metric-reference outbox-ddl; do
  part "the page $page" in_folder website bun "scripts/$page.mjs"
done
# The page index reads the title and the summary of every page, the generated pages above too.
part "the page index llms.txt" in_folder website bun scripts/llms-txt.mjs
[ "$list" = yes ] || python3 -I scripts/generated_files_map.py end "$state"
[ "$list" = yes ] || echo "every program ran${changed:+ that the change needs}"
