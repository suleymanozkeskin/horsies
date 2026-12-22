#!/usr/bin/env bash
# Builds webui/ into webui/dist (ignored by git) and fails when the build that
# the core embeds, core/webui-dist, differs from it: a changed file, a missing
# file or a file too many. It changes nothing in core/webui-dist and reads no
# git state, so it also runs on a copy of the tree.
set -euo pipefail

webui_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
core_dist="$webui_dir/../core/webui-dist"

cd "$webui_dir"
bun run typecheck
bun x vite build --outDir dist --emptyOutDir

if ! diff -rq dist "$core_dist"; then
  echo "core/webui-dist is stale; run 'cd webui && bun run build' and commit the result" >&2
  exit 1
fi
echo "core/webui-dist matches the build of webui/"
