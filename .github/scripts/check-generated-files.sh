#!/usr/bin/env bash
# Compares the generated files that need no Rust build with their sources. Writes nothing.
#
# scripts/write_generated_files.sh writes them. Every comparison runs, also after a failure.
# Needs: uv, node, and python3 of 3.11 or later.
# Exit status: nonzero if a file is stale.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

stale=()
compare() { # <what> <command> [arguments]
  local what="$1" output
  shift
  if output="$("$@" 2>&1)"; then
    echo "ok     $what"
  else
    printf 'STALE  %s\n%s\n' "$what" "$output"
    stale+=("$what")
  fi
}
same_as_written() { diff "$1" <("${@:2}"); } # <file> <command that prints it>
code_sets_of_the_core() {
  local copy
  copy="$(mktemp)"
  scripts/sync_model_code_sets.sh spec/model/generated/code-sets.toml spec/model/catalog.toml "$copy" >/dev/null &&
    diff core/tests/fixtures/model/code-sets.toml "$copy"
}
python_tests() {
  uv run -q --no-project --python 3.13 --with pytest pytest -q --tb=short -p no:cacheprovider -W ignore \
    -c clients/python/pyproject.toml --rootdir . --noconftest "$@"
}
errors_page() {
  uv run -q --no-project --python 3.13 --with pydantic python website/scripts/errors_reference_alone.py --check --reasons spec/model/reasons.toml
}

compare "the code sets of the specification" python3 -I spec/tools/gen_code_sets.py --check
compare "the blocking stubs of the specification" python3 -I spec/tools/gen_blocking.py --check
compare "the capability table" python3 -I spec/tools/gen_capability_table.py --check
compare "the code sets in the fixtures of the core" code_sets_of_the_core
compare "the row rules of the schema" python3 tools/row-rules/generate.py --schema core/store/baseline/0001_schema.sql --out core/store/baseline/0002_row_rules.sql --check
compare "the rules of the check of the surfaces" python3 -I spec/tools/test_check_parity_rules.py
compare "the names of the sets in the specification" python3 -I spec/tools/set_names.py
compare "the Python surface against the model" python3 -I spec/tools/check_parity.py --language python
compare "the Rust surface against the model" python3 -I spec/tools/check_parity.py --language rust
compare "the generated files of the Python client" python_tests clients/python/tests/unit/test_generators_reproduce_committed_files.py
compare "the public names of the Python client" python3 -I clients/python/tools/gen_init.py --check spec/python/perennial clients/python/perennial
compare "the bounds of the Python client" python_tests clients/python/tests/unit/test_bounds_registry.py
compare "the texts of the Python client" python3 -I clients/python/tools/doc_texts.py --check
compare "the build texts of the clients" python3 -I scripts/gen_build_text.py --check
compare "the inventory of the numeric constants" same_as_written crossclient/bounds_core_inventory.tsv python3 -I crossclient/list_rust_constants.py
compare "the Rust skill names table" python3 -I clients/rust/scripts/gen_skill_table.py --check
compare "the errors page of the Python client" errors_page
for page in metric-reference outbox-ddl changelog llms-txt; do
  compare "the page $page" node "website/scripts/$page.mjs" --check
done
compare "the guarantees page and promise traceability" uv run -q --no-project --python 3.13 python faults/evidence_page write --check

[ "${#stale[@]}" -eq 0 ] || { echo "::error::${#stale[@]} generated files are stale: scripts/write_generated_files.sh writes them"; exit 1; }
