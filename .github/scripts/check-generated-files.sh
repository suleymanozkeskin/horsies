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
# The program of the page loads the client, which needs its native module. It reads only enums of the client, so it gets
# the folder of the package and a stand-in for that module.
errors_page() {
  uv run -q --no-project --python 3.13 --with pydantic python - <<'PY'
import runpy
import sys
import types


class AnyMember(type):
    def __getattr__(cls, name: str) -> type:
        if name.startswith('__'):
            raise AttributeError(name)
        return stand_in(name)


def stand_in(name: str) -> type:
    return AnyMember(name, (), {'__init__': lambda self, *values, **named: None})


class NativeModule(types.ModuleType):
    def __getattr__(self, name: str) -> type:
        if name.startswith('__'):
            raise AttributeError(name)
        setattr(self, name, stand_in(name))
        return self.__dict__[name]


package = types.ModuleType('perennial')
package.__path__ = ['clients/python/perennial']
package.__file__ = 'clients/python/perennial/__init__.py'
sys.modules['perennial'] = package
package._core = sys.modules['perennial._core'] = NativeModule('perennial._core')
sys.argv = ['website/scripts/errors_reference.py', '--check', '--reasons', 'spec/model/reasons.toml']
runpy.run_path(sys.argv[0], run_name='__main__')
PY
}

compare "the code sets of the specification" python3 -I spec/tools/gen_code_sets.py --check
compare "the blocking stubs of the specification" python3 -I spec/tools/gen_blocking.py --check
compare "the capability table" python3 -I spec/tools/gen_capability_table.py --check
compare "the code sets in the fixtures of the core" code_sets_of_the_core
compare "the row rules of the schema" python3 tools/row-rules/generate.py --schema core/store/baseline/0001_schema.sql --out core/store/baseline/0002_row_rules.sql --check
compare "the Python surface against the model" python3 -I spec/tools/check_parity.py --language python
compare "the Rust surface against the model" python3 -I spec/tools/check_parity.py --language rust
compare "the generated files of the Python client" python_tests clients/python/tests/unit/test_generators_reproduce_committed_files.py
compare "the public names of the Python client" python3 -I clients/python/tools/gen_init.py --check spec/python/perennial clients/python/perennial
compare "the bounds of the Python client" python_tests clients/python/tests/unit/test_bounds_registry.py
compare "the texts of the Python client" python3 -I clients/python/tools/doc_texts.py --check
compare "the build texts of the clients" python3 -I scripts/gen_build_text.py --check
compare "the inventory of the numeric constants" same_as_written crossclient/bounds_core_inventory.tsv python3 -I crossclient/list_rust_constants.py
compare "the errors page of the Python client" errors_page
for page in metric-reference outbox-ddl changelog llms-txt; do
  compare "the page $page" node "website/scripts/$page.mjs" --check
done

[ "${#stale[@]}" -eq 0 ] || { echo "::error::${#stale[@]} generated files are stale: scripts/write_generated_files.sh writes them"; exit 1; }
