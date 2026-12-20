#!/bin/sh
# Copies the exact code sets of the API model into the fixtures of the core.
#
# Usage: scripts/sync_model_code_sets.sh [path to model/generated/code-sets.toml]
#
# With no argument the file is read from the roadmap folder of the main
# checkout (the folder is not part of a worktree). The core test
# `operations::code_set_pins` reads the copy. Codes that the catalog lists in
# `catalog_client_only` for other clients than Rust are left out: the core
# holds no such code.
set -eu
repo_root=$(git rev-parse --show-toplevel)
main_checkout=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
default_source="$main_checkout/roadmap/durable-execution/redesign/api/v10/model/generated/code-sets.toml"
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
target="$repo_root/core/tests/fixtures/model/code-sets.toml"
python3 - "$source_path" "$catalog_path" "$target" <<'PY'
import pathlib
import re
import sys
import tomllib

source = pathlib.Path(sys.argv[1])
catalog = pathlib.Path(sys.argv[2])
target = pathlib.Path(sys.argv[3])
catalogs = tomllib.loads(catalog.read_text(encoding="utf-8"))
client_only = {
    code
    for entries in catalogs.get("catalog_client_only", {}).values()
    for code, clients in entries.items()
    if "rust" not in clients
}


def filter_line(line: str) -> str:
    match = re.match(r"^([A-Za-z0-9_]+) = (\[.*\])$", line)
    if match is None:
        return line
    key, values = match.groups()
    codes = tomllib.loads("codes = " + values)["codes"]
    kept = [code for code in codes if code not in client_only]
    return key + " = [" + ", ".join('"' + code + '"' for code in kept) + "]"


lines = source.read_text(encoding="utf-8").splitlines()
target.write_text("\n".join(filter_line(line) for line in lines) + "\n", encoding="utf-8")
PY
echo "sync_model_code_sets: copied $source_path to $target without client-only codes"
