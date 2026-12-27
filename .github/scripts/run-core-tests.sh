#!/usr/bin/env bash
# Runs the program of build-core-tests.sh as cargo does: in the folder of the package. Fails when a name filter matches no
# test (require-tests.sh).
#   run-core-tests.sh <archive .tar.zst> [arguments of the test program]
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/require-tests.sh"

[ "$#" -ge 1 ] || { echo "usage: run-core-tests.sh <archive .tar.zst> [arguments of the test program]" >&2; exit 2; }
archive="$1"
shift
# The unpacked program goes at the end, also after a red test. So the program does not take the place of this shell
# (exec), and the shell hands a stop signal on to it: a cancelled job must not leave a program that holds its databases.
folder="$(mktemp -d)"
trap 'rm -r "$folder"' EXIT
zstd -q -d -c "$archive" | tar -C "$folder" -xf -
cd "$(dirname "${BASH_SOURCE[0]}")/../../core"

core_tests() { "$folder/perennial-core-tests" "$@"; }

require_tests core_tests "$@"
"$folder/perennial-core-tests" "$@" &
program=$!
trap 'kill -TERM "$program" 2>/dev/null || true' TERM INT HUP
status=0
wait "$program" || status=$?
# A signal ends the first `wait` before the program has ended.
while kill -0 "$program" 2>/dev/null; do
  status=0
  wait "$program" || status=$?
done
exit "$status"
