#!/bin/sh
# Copies the reasons and the exact code sets of the API model into the fixtures
# of the core.
#
# Usage: scripts/sync_model_code_sets.sh [path to model/generated/code-sets.toml [path to model/catalog.toml [target]]]
#
# With no argument the file is read from `spec/model/generated/code-sets.toml`
# at the repository root, and written to the fixtures of the core. The core test `operations::code_set_pins` reads the
# copy. Codes that the catalog lists in `catalog_client_only` for other clients
# than Rust are left out: the core holds no such code.
set -eu
# The repository of this script. Git would name the repository of the current folder: none in a copy without .git, and
# another one when the caller stands in another worktree or the copy lies inside a repository.
repo_root=$(cd "$(dirname "$0")/.." && pwd)
default_source="$repo_root/spec/model/generated/code-sets.toml"
source_path=${1:-$default_source}
catalog_path=${2:-"$(dirname "$source_path")/../catalog.toml"}
if [ ! -f "$source_path" ]; then
    echo "sync_model_code_sets: no file at $source_path" >&2
    exit 1
fi
if [ ! -f "$catalog_path" ]; then
    echo "sync_model_code_sets: no catalog at $catalog_path" >&2
    exit 1
fi
target=${3:-"$repo_root/core/tests/fixtures/model/code-sets.toml"}
python3 - "$source_path" "$catalog_path" "$target" <<'PY'
import pathlib
import re
import sys
import tomllib

source = pathlib.Path(sys.argv[1])
catalog = pathlib.Path(sys.argv[2])
target = pathlib.Path(sys.argv[3])
catalogs = tomllib.loads(catalog.read_text(encoding="utf-8"))
CATALOG_OF_KEY = {
    "TransientError": "TransientCode",
    "DeployError": "DeployCode",
    "InvalidCall": "InvalidCallCode",
}
"""The catalog whose codes a key of the file lists. One text can be a code of two catalogs, and only one of them can be
client-only."""


def client_only_of(key: str) -> set[str]:
    """The codes of the catalog of `key` that the Rust client, and so the core, cannot give."""
    entries = catalogs.get("catalog_client_only", {}).get(CATALOG_OF_KEY.get(key, key), {})
    return {code for code, clients in entries.items() if "rust" not in clients}


def filter_line(line: str) -> str:
    match = re.match(r"^([A-Za-z0-9_]+) = (\[.*\])$", line)
    if match is None:
        return line
    key, values = match.groups()
    codes = tomllib.loads("codes = " + values)["codes"]
    client_only = client_only_of(key)
    kept = [code for code in codes if code not in client_only]
    return key + " = [" + ", ".join('"' + code + '"' for code in kept) + "]"


lines = source.read_text(encoding="utf-8").splitlines()
target.write_text("\n".join(filter_line(line) for line in lines) + "\n", encoding="utf-8")
PY
echo "sync_model_code_sets: copied $source_path to $target without client-only codes"
