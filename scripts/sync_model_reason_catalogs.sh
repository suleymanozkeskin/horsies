#!/bin/sh
# Copies the nine reason catalogs of the API model into the fixture of the TypeScript code generator.
#
# Usage: scripts/sync_model_reason_catalogs.sh [path to model/catalog.toml]
#
# With no argument the file is read from `spec/model/catalog.toml` at the repository root.
# The fixture `clients/typescript/codegen/model/reason-catalogs.toml` is the one source of
# `ANY_REASON_CODES` (`perennial/src/engine/reason_codes.ts`): `perennial-typescript-codegen` renders the module from it.
# The nine catalogs are the members of `AnyReasonCode`, in the order of the model. A code that the model lists in
# `catalog_client_only` for the catalog without `typescript` is left out: the TypeScript client holds no such code.
set -eu
# The repository of this script. Git would name the repository of the current folder: none in a copy without .git, and
# another one when the caller stands in another worktree or the copy lies inside a repository.
repo_root=$(cd "$(dirname "$0")/.." && pwd)
if [ "$#" -gt 1 ]; then
    echo "sync_model_reason_catalogs: usage: scripts/sync_model_reason_catalogs.sh [path to model/catalog.toml]" >&2
    exit 2
fi
source_path=${1:-"$repo_root/spec/model/catalog.toml"}
if [ ! -f "$source_path" ]; then
    echo "sync_model_reason_catalogs: no file at $source_path" >&2
    exit 1
fi
target="$repo_root/clients/typescript/codegen/model/reason-catalogs.toml"
mkdir -p "$(dirname "$target")"
python3 - "$source_path" "$target" <<'PY'
import pathlib
import sys
import tomllib

source = pathlib.Path(sys.argv[1])
target = pathlib.Path(sys.argv[2])
model = tomllib.loads(source.read_text(encoding="utf-8"))
ANY_REASON_CATALOGS = [
    "TransientCode",
    "DeployCode",
    "CallerTransactionCode",
    "InvalidCallCode",
    "ReasonCode",
    "BuiltInCode",
    "WorkflowFailureCause",
    "CancelCause",
    "DeadlineCause",
]
client_only = model.get("catalog_client_only", {})
out = [
    "# The reason catalogs of the API model that make up AnyReasonCode, for the TypeScript client.",
    "# Copied from model/catalog.toml by scripts/sync_model_reason_catalogs.sh. Do not edit.",
]
for name in ANY_REASON_CATALOGS:
    members = model["catalog"][name]["members"]
    not_typescript = {code for code, clients in client_only.get(name, {}).items() if "typescript" not in clients}
    kept = [code for code in members if code not in not_typescript]
    out.append("")
    out.append(f"[catalog.{name}]")
    out.append("members = [")
    for code in kept:
        out.append(f'  "{code}",')
    out.append("]")
target.write_text("\n".join(out) + "\n", encoding="utf-8")
PY
echo "sync_model_reason_catalogs: copied the reason catalogs of $source_path to $target"
