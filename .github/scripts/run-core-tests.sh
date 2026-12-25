#!/usr/bin/env bash
# Runs the program of build-core-tests.sh as cargo does: in the folder of the package.
#   run-core-tests.sh <archive .tar.zst> [arguments of the test program]
set -euo pipefail

[ "$#" -ge 1 ] || { echo "usage: run-core-tests.sh <archive .tar.zst> [arguments of the test program]" >&2; exit 2; }
archive="$1"
shift
folder="$(mktemp -d)"
zstd -q -d -c "$archive" | tar -C "$folder" -xf -
cd "$(dirname "${BASH_SOURCE[0]}")/../../core"
exec "$folder/horsies-core-tests" "$@"
