#!/usr/bin/env bash
# Runs the program of build-core-tests.sh as cargo does: in the folder of the package. Fails when a name filter matches no
# test (require-tests.sh).
#   run-core-tests.sh <archive .tar.zst> [arguments of the test program]
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/require-tests.sh"

[ "$#" -ge 1 ] || { echo "usage: run-core-tests.sh <archive .tar.zst> [arguments of the test program]" >&2; exit 2; }
archive="$1"
shift
folder="$(mktemp -d)"
zstd -q -d -c "$archive" | tar -C "$folder" -xf -
cd "$(dirname "${BASH_SOURCE[0]}")/../../core"

core_tests() { "$folder/horsies-core-tests" "$@"; }

require_tests core_tests "$@"
exec "$folder/horsies-core-tests" "$@"
