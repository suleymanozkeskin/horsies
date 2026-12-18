#!/bin/sh
# Copies the exact code sets of the API model into the fixtures of the core.
#
# Usage: scripts/sync_model_code_sets.sh [path to model/generated/code-sets.toml]
#
# With no argument the file is read from the roadmap folder of the main
# checkout (the folder is not part of a worktree). The core test
# `operations::code_set_pins` reads the copy.
set -eu
repo_root=$(git rev-parse --show-toplevel)
main_checkout=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
default_source="$main_checkout/roadmap/durable-execution/redesign/api/v10/model/generated/code-sets.toml"
source_path=${1:-$default_source}
if [ ! -f "$source_path" ]; then
    echo "sync_model_code_sets: no file at $source_path" >&2
    exit 1
fi
target="$repo_root/core/tests/fixtures/model/code-sets.toml"
cp "$source_path" "$target"
echo "sync_model_code_sets: copied $source_path to $target"
